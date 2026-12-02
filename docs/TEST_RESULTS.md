# 实测报告：ZIP SHA-256 批量清单台

- 日期：2026-12-02（转交功能交付轮，沙箱环境，Python 3.11.2，Linux）
- 被测代码：`app/`（Flask 3.0.3 + gunicorn 23.0.0，依赖版本见 `requirements.txt`）
- 原始日志：[`evidence/scheduler-test.log`](evidence/scheduler-test.log)、
  [`evidence/handoff-test.log`](evidence/handoff-test.log)、
  [`evidence/e2e-check.log`](evidence/e2e-check.log)、
  [`evidence/compose-config.txt`](evidence/compose-config.txt)

> 2026-12-02 新增“单包转交（handoff）”能力，本轮全量复测结果：
> 调度单测 **10/10**、转交集成测试 **45/45**、端到端 **111/111**，
> 全部通过；gunicorn 日志无 error/traceback。新增细节见下文 §6。
> 以下 §1–§5 为 2026-12-01 基线轮记录（数据保持不变）。

## 1. 验证手段

| 层级 | 命令 | 结果 |
| --- | --- | --- |
| 语法编译 | `.venv/bin/python -m py_compile app/*.py scripts/*.py tests/*.py` | COMPILE-OK |
| 前端 JS 语法 | 抽取 `index.html` 内联脚本 `node --check` | JS-SYNTAX-OK（17,400 字符） |
| 调度核心单测 | `.venv/bin/python tests/test_fair_scheduler.py` | **10/10 通过** |
| 端到端（Flask 直跑） | `PORT=8123 python -m app.server` 后 `BASE_URL=http://127.0.0.1:8123 python scripts/e2e_check.py` | **66/66 通过**（首轮，修复派工元数据回写前曾暴露 1 个真实缺陷，见 §5） |
| 端到端（gunicorn，Docker 入口同款） | `gunicorn -w 1 --threads 8 --worker-class gthread -b 127.0.0.1:8124 app.server:app` 后跑同一 E2E | **73/73 通过**（最终代码，含目录条目场景） |
| 容器入口命令原样冒烟 | 与 `Dockerfile` CMD 完全一致：`gunicorn -w 1 --threads 8 --worker-class gthread -b 0.0.0.0:8000 ...` | `/healthz` 200、`/` 200（30,631 字节）、`/api/samples` 返回 5 个样包 |
| Compose 配置校验 | `docker-compose v2.30.3 config -f docker-compose.yml`（独立二进制，无需 daemon） | 退出码 0，服务/端口/挂载/健康检查/卷均正确展开 |
| 独立哈希交叉核对 | `unzip -q pkg-beta.zip` 解压到全新空目录 + `sha256sum`，与服务补算后清单 `format=text` 逐行比对 | **4/4 完全一致** |

> 说明：本沙箱没有 Docker daemon、没有 root/sudo、用户命名空间被禁用
> （`unshare -Ur` → Operation not permitted），因此**无法在此环境实际执行
> `docker compose up --build`**。Dockerfile 用到的依赖已按锁定版本在同版本
> Python  venv 中安装，容器启动命令已用 gunicorn 原样实测；Compose 文件通过
> 官方 compose v2 客户端 `config` 校验。Docker 实跑留给有 daemon 的环境
> （见 README「未完成项」）。

## 2. 调度并行性实测（核心需求）

调度器 = 全局 `FairQueue` + 恰好 2 个 worker 线程（两个执行名额），
按包做 round-robin 游标派工。每个任务记录 `dispatch_seq / worker_id /
slots_active_at_dispatch / started_ms / finished_ms`。

### 2.1 单元测试：严格轮询与两名额并发

`tests/test_fair_scheduler.py` 中两个包各 4 个任务、任务耗时 20ms，
全部任务先入队再启动 worker，派工序号排序结果为：

```
["A1", "B1", "A2", "B2", "A3", "B3", "A4", "B4"]   # 严格 A/B 交替
```

- 并发峰值 = 2（断言 `max_seen == 2` 且永不超过 2）；
- 单包 4 任务 ×120ms：实测总墙钟 **< 0.40s**（串行下界 0.48s，两波约 0.24s），
  且存在时间区间重叠的任务对；
- 运行中追加任务（模拟补算入队）能被空闲 worker 继续取走。

结果：`结果：10 通过，0 失败 / ALL SCHEDULER TESTS PASSED`。

### 2.2 端到端：HTTP 路径下两包同时等待

批次 B：`pkg-delta-many.zip`（8 文件）+ `pkg-beta.zip`（4 文件，
其中 `data/records.csv` 带首次读故障），创建时传 `slow_ms=300`
（每个文件计算前额外等待 300ms，仅用于让并发现象可观测）。

服务端按 `dispatch_seq` 还原的**实际派工包序列**为：

```
DDDBDBDBDBDD        # D=delta  B=beta
```

解读：批次创建请求在极短时间内逐个入队，两个 worker 在 B 队列注册前
已取走 D1、D2（两个名额占满，各睡 300ms）；第 3 个派工 D3 与第 4 个
派工 B1 起，两个包队列都已就绪，游标严格按 D→B 交替，
即 `D3,B1,D4,B2,D5,B3,D6,B4`；B 耗尽后剩余 D7、D8。
E2E 对此的断言（比“硬编码严格序列”更贴近真实提交时序）全部通过：

- 两个包都被派工；派工切换次数 ≥ 6（实测 8 次）；
- B 的首个派工序号 ≤ D 第 4 次派工序号（两包几乎同时开始推进，无饿死）；
- 用 `started_ms/finished_ms` 计算的全局并发峰值 **= 2 且 ≤ 2**；
- 存在 delta 与 beta 文件**时间区间交叠**的任务对（两包确实在同时算）；
- 批次 12 个任务端到端 **1.82s**（串行下界 12×0.30 = 3.60s；
  两名额理想值 ≈ 6 波 × 0.30 = 1.80s，实测吻合）。

### 2.3 端到端：只有一包待算时两个文件并行

批次 C：仅 `pkg-delta-many.zip`（8 文件），`slow_ms=300`：

- 包内并发峰值 = 2，存在重叠文件对；
- 端到端 **1.22s**（串行下界 8×0.30 = 2.40s；两名额四波理想 ≈ 1.20s，实测吻合）；
- 8 个 SHA-256 与 E2E 内独立 `zipfile` 计算逐一一致。

## 3. 故障注入与定向补算实测

样例侧车 `samples/pkg-beta.zip.faults.json`：

```json
{ "version": 1, "fail_first_read": ["data/records.csv"] }
```

批次 D/E（beta，无延迟）完整链路：

1. 首跑终态 `needs_retry`：恰好 1 个失败项 `data/records.csv`，
   `attempts=1`，错误为
   `InjectedReadError: 故障注入：文件"data/records.csv"的首次读取被模拟为失败…`，
   `fault_triggered=true`；其余 3 项 `done`。
2. 未齐套时请求清单：`GET .../manifest?format=json` → **HTTP 409**
   （`code=MANIFEST_NOT_READY`），下载按钮在页面上也是禁用态。
3. 记录 3 个已完成项的 `{item_id: sha256}` 快照；调用包级补算
   `POST .../packages/<pid>/retry` → `requeued=1`。
4. 补算后整包 `completed`：失败项 `attempts=2` 且得到摘要
   （故障只触发一次，第二次读取正常）；
   **3 个原有摘要按 item id 逐一比对完全不变**。
5. 清单 JSON 200：`algorithm=SHA-256`、`file_count=4`、
   `Content-Disposition: attachment; filename="pkg-beta.manifest.json"`，
   清单内哈希与独立计算一致；`format=text` 返回 4 行
   `<sha256>  <path>` 标准格式，含 `data/records.csv` 正确哈希。

另外两条补算路径也实测通过：

- `pkg-gamma.zip`（故障目标 `bin/firmware.bin`）：调用**单文件**补算端点
  `.../items/<iid>/retry` → `requeued=1`，补算后包齐备、哈希复核一致；
  对已完成项再调补算 → **409**。
- 上传 `pkg-alpha.zip` 并在创建批次时显式传 `faults:["README.md"]`
  （上传包无侧车）：首跑 1 失败 → **整批**补算
  `POST /api/batches/<bid>/retry-failed` → `requeued=1` → 5 文件全部完成、
  哈希复核一致。

## 4. 其他核对

- **中文/空格路径**：`pkg-epsilon-utf8.zip` 含 `报告/升级说明.txt`、
  `assets/图标.svg`、`data/统计 摘要.json`，侧车故障目标为中文路径，
  列表发现与注入均正确（E2E A 组断言）。
- **目录条目**：构造含显式 `dir/` 目录条目的 ZIP 上传，批次只生成
  `dir/a.txt`、`root.txt` 两个文件项，目录被跳过，哈希正确（H 组 4 项）。
- **路径穿越防护**：`ref=sample:../../etc/passwd` → 400；不存在批次 → 404；
  空选择 → 400；非 ZIP 上传 → 400（保存前 `zipfile.is_zipfile` 校验并删除）。
- **多包建批原子性**：同一次请求传 `[合法 alpha, 不存在的 zip]` → 400
  「样包不存在」，且 `/healthz` 的 `batch_count=0`（两阶段构建：全部包
  解析成功后才登记批次并入队，不留半截在跑的孤儿批次）。
- **独立工具交叉核对（beta 全部 4 文件）**：

```
79d758ff…5e5766  ./README.txt                 == 服务清单 README.txt
f868a644…dbe936a0  ./assets/logo.svg          == 服务清单 assets/logo.svg
068bb5c7…bb6b7b595  ./data/records.csv        == 服务清单 data/records.csv（补算后）
894d08a8…9285f5d  ./scripts/deploy.sh         == 服务清单 scripts/deploy.sh
```

- **接收方 CLI 核对脚本** `scripts/verify_manifest.py`（新增）：
  - 正确 JSON 清单核对 `pkg-beta.zip`：4/4 OK，退出码 0；
  - 正确 `SHA256SUMS` 文本：4/4 OK，退出码 0；
  - 把清单中 `README.txt` 的哈希篡改为 64 个 `0`：输出 `MISMATCH README.txt`、
    `3 一致，1 不一致`、「核对未通过」，退出码 **1**（防篡改有效）。
- **最终 E2E 汇总**：`E2E 结果：73 通过，0 失败 / ALL E2E CHECKS PASSED`
  （gunicorn 最终代码运行，日志见 `evidence/e2e-check.log`；
  该日志中每个 `check` 含 HTTP 状态断言共 73 行 PASS）。
- 服务运行期间 gunicorn 日志无 error/traceback。

## 5. 过程中发现并修复的缺陷（交付前核对）

1. **派工观测信息未回写**：初版 worker 只更新了 FileItem 状态，
   队列在 `Task` 上记录的 `dispatch_seq/worker_id/slots_active` 没有复制到
   FileItem，导致批次快照中派工序号为空、E2E B 组首次运行失败。
   已在 worker 置 RUNNING 时回写；修复后派工序列可完整还原
   （本轮报告数据均来自修复后代码）。
2. **测试桩线程收尾**：调度单测最初用 `join(timeout=5)` 等待
   “完成数达标后仍阻塞在 acquire”的 worker，导致计时被拖到 5s 并在
   close 时打印线程异常。已让 `FairQueue.acquire` 关闭时返回 `None`、
   worker 干净退出，测试改为收集齐记录后 close + join，计时只取最后任务结束时刻。
3. **目录条目**：自查发现真实 ZIP 的目录条目会被当成 0 字节文件哈希；
   已在样包计数与建批时过滤 `is_dir`，并新增 H 组回归。

## 6. 单包转交（handoff）实测（2026-12-02 新增）

### 6.1 实现要点回顾

- `FairQueue.rehome(old_key, new_key, new_batch_id)`：把旧包 deque 中
  **尚未派工**的任务整体搬到新包 deque 并改写 `Task.batch_id`，旧键注销；
  任务一一移动，队列任务总量不变（不新增/不复制 → 转交不重复派工）。
- `BatchManager` 新增包级索引 `_package_index`（包 id → Package）与
  `_package_batch_index`（包 id → 当前批次 id）：worker 取到任务后按
  **包 id 的当前归属**解析批次，因此转交瞬间已在读取的文件不中断、
  不重派，完成后直接计入接手批。
- `transfer_package` 在 `_batches_lock` 内完成“校验 → 建接手批 →
  rehome → 迁移 Package → 更新索引/幂等表 → 双侧事件”，前置校验
  （404/409）全部在任何状态变更之前抛出；`_transfers` 保证重复转交
  返回同一个新批次。

### 6.2 转交集成测试 `tests/test_handoff.py`（45/45 通过）

| 组 | 场景 | 关键断言 |
| --- | --- | --- |
| [1] | `FairQueue.rehome` 单元行为 | 搬迁数准确、旧键注销、`batch_id` 改写、队列总量不变、未知旧键返回 0 |
| [2] | 转交基本语义（beta 带 1 失败） | 新批 `source_batch_id` 回指；原批移除该包且统计总量减少；失败状态、已算摘要、attempts 按 item id 逐项不变；双侧事件与 `via=handoff` 建批记录齐全 |
| [3] | 原批仅剩一包 | 抛 `PermissionError`、包与统计不变、无转交记录、批次总数不增加 |
| [4] | **读取途中转交**（delta 8 文件 ×300ms） | 转交瞬间存在 running 文件；接手批 8 文件全 done；**attempts 全为 1（无重派）**；在跑文件完成后归入接手批；原批 alpha 独立完成；worker 仍为 2 个 |
| [5] | 待派 + 已受理补算随包走（gamma） | 补算入队后立即转交，`rehomed_tasks` 与队列搬迁数一致；接手批补算后齐备（失败项 attempts=2）；JSON 与 SHA256SUMS 均可从接手批下载 |
| [6] | 幂等（串行 + 并发双击） | 串行重复返回同一新批且 `rehomed=0`；两个线程经 `Barrier` 同时对源批同一包首次转交，只生成一个接手批（一次 201 一次幂等），源批只少一包 |
| [7] | 新旧批共用两个名额 | 转交后 2 秒窗口内反复采样 `active_slots`，峰值恰为 2 且永不超过 |

### 6.3 端到端新增场景（HTTP，gunicorn 同款入口）

`scripts/e2e_check.py` 在原 73 项基础上新增 I/J 两组共 38 项，
总计 **111/111 通过**：

- **[I] 读取途中转交**：delta-many + beta 建批（`slow_ms=300`），轮询到
  delta 出现 running 后调用转交 → 201；断言接手链接 `/?batch=<新批>`、
  原批立即只剩 beta 且 `total` 由 12 降为 4、接手批 delta 8 文件全 done
  且 attempts 全 1、摘要与独立 SHA-256 一致、清单 200 可下载；原批 beta
  的失败保留并可正常补算至 completed；对同一包再次转交 → **200 幂等**、
  `new_batch_id` 相同、`rehomed_tasks=0`。
- **[J] 失败项随包转交 + 留一包保护**：gamma（1 失败）转交后接手批仍为
  1 failed、已算摘要与失败错误信息按 item id 保留；接手人在**新批**补算
  成功并下载 SHA256SUMS（含固件正确哈希）；源批仅剩 alpha 时再转交 →
  **409 `BATCH_MUST_KEEP_ONE`**，且 alpha 仍在原批正常完成；不存在的
  批次/包转交 → 404。
- 另用真实并发双 `curl` 复核双击：同一转交端点同时两请求，分别得到
  201 与 200、`new_batch_id` 完全相同、源批只少一个包。

### 6.4 前端核对

- `index.html` 内联脚本经 `node --check` 通过；
- 首页 HTML 含「📤 转交给另一组」按钮与 `handleTransfer` 逻辑；
  单包批次按钮自动禁用并提示“原批次至少要保留一个包”；
- 转交成功后页面渲染接手面板（链接 + 复制 + 打开按钮），当前批次视图
  自动刷新、被转交包卡片消失；接手批横幅显示来源批次，事件日志新增
  「转交移出/转交接手」两类记录。

### 6.5 Docker / Compose 状态

本轮未改动 `Dockerfile` 与 `docker-compose.yml`。当前沙箱不存在任何
docker 二进制（`which docker` 为空），无法实跑 `compose up` 或
`compose config`；容器启动命令
`gunicorn -w 1 --threads 8 --worker-class gthread -b 0.0.0.0:8000
app.server:app` 已在本机 venv 原样运行并通过全部 111 项 E2E。
基线轮的 compose v2 `config` 校验记录仍保留在
[`evidence/compose-config.txt`](evidence/compose-config.txt)。
