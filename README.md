# ZIP 交接包 · SHA-256 批量清单台

交接升级包时，接收方需要核对 ZIP 里的**每个文件**。本项目提供一个 Flask
批处理页：发布员可一次勾选多份本地 ZIP 样包，系统列出包内全部文件，
在**全局共用的 2 个执行名额**内逐文件计算 SHA-256，页面实时显示每个文件
的状态；读取失败的文件可**只补算失败项**（已算出的摘要保留）；每包所有
文件摘要齐备后才开放该包的清单下载（JSON 清单与标准 `SHA256SUMS` 文本）。

- 后端：Python 3.11 + Flask 3.0.3 + gunicorn 23.0.0，仅用标准库处理 ZIP/哈希/线程。
- 前端：单个 `templates/index.html`，原生 HTML/CSS/JS，无构建步骤、无外部 CDN。
- 部署：`docker compose up --build` 即可启动（见下）。
- 验证：调度单测 10/10、转交单测 45/45、端到端 111/111（gunicorn 单 worker
  多线程，Docker 入口同款命令），并与 `unzip`+`sha256sum` 独立交叉核对一致。
  详见 [`docs/TEST_RESULTS.md`](docs/TEST_RESULTS.md)。

## 需求与实现对照

| 需求 | 实现位置与方式 |
| --- | --- |
| 同时为几份本地 ZIP 样包生成清单 | 首页扫描 `SAMPLES_DIR/*.zip`（默认 `samples/`，Compose 只读挂载），支持多选；也支持页面上传 ZIP。`POST /api/batches` 一次接收多个 `ref` |
| 列出包内文件 | 建批时用 `zipfile` 读中央目录，生成每个文件项（路径、未压缩大小；跳过目录条目），页面文件表逐行展示 |
| 计算单个文件摘要 | `app/core.py:hash_zip_entry`：`ZipFile.open` 解压流 + 1MiB 分块 `hashlib.sha256`，并校验读取字节数与 ZIP 目录大小 |
| 生成清单 | 包内全部 done 后 `Package.build_manifest` 生成结构化清单（路径/大小/SHA-256/生成时间），落盘 `DATA_DIR/manifests/<batch>/<pkg>.manifest.json`，并支持 JSON / `sha256sum` 文本两种下载 |
| **共用两个执行名额** | `BatchManager` 启动恰好 2 个 worker 线程（`FairQueue` + 2 workers），全站所有批次/包共享；快照暴露 `scheduler.active_slots/max_slots` 与页面名额灯 |
| 只有一包待算时能同时算两个文件 | 两个 worker 从同一包队列取任务；实测单包 8 文件 ×300ms 延迟下并发峰值 2、墙钟 1.22s（串行约 2.40s） |
| 两包都在等摘要时都要继续派工 | `FairQueue._pick_locked` 按**包级 round-robin 游标**派工（选中一包后游标移到下一包），单测严格序列 `A1,B1,A2,B2,...`；E2E 实测跨包时间重叠与交替派工 |
| 网页显示各文件处理状态 | 每秒轮询 `GET /api/batches/<id>`；每行显示 待算/计算中/已完成/读取失败、尝试次数、完整哈希（点击复制）、起止时间、错误原因；另有汇总进度条、名额占用、调度事件日志 |
| 只补算读取失败的文件、保留已算摘要 | 包级 / 单文件 / 整批三个补算端点；只把 `status=failed` 的项重置入队，done 项及其 `sha256` 不触碰。E2E 断言补算前后 3 个已完成摘要按 item id 完全不变 |
| **处理中把单个 ZIP 转交给另一组** | 包卡片「📤 转交给另一组」→ `POST /api/batches/<id>/packages/<pid>/transfer`：整包（文件项/摘要/失败状态原样）移入一个新接手批次并返回接手链接 `/?batch=<新批>`；原批至少留一包（否则 409）；重复转交同一包幂等返回**同一个新批次**。详见下节「单包转交（handoff）语义」 |
| 每包摘要齐了才开放清单下载 | 前端未齐时渲染禁用的「🔒 清单下载（摘要未齐）」；后端 `manifest_bytes` 对未齐包返回 **409**（E2E 覆盖闸门） |
| Docker Compose 启动 | `Dockerfile`（python:3.11-slim + gunicorn）+ `docker-compose.yml`（端口 8000、样例只读挂载、`batch-data` 卷、健康检查） |
| 样例可让指定文件首次读取失败 | `scripts/make_samples.py` 生成 5 个确定性样包；故障由 `<zip>.faults.json` 侧车声明，`FaultyEntryStream` 在首次读取时注入一次 `InjectedReadError`，补算即恢复 |

## 目录结构

```
/workspace
├── app/
│   ├── __init__.py
│   ├── core.py                 # 领域模型、FairQueue 公平调度、哈希、故障注入、BatchManager
│   └── server.py               # Flask 路由 / JSON API / 页面 / 错误处理
├── app/templates/
│   └── index.html              # 批处理页（原生 JS，轮询渲染，ZIP 文件名一律 textContent）
├── scripts/
│   ├── make_samples.py         # 生成 5 个确定性样例 ZIP + 故障侧车
│   ├── e2e_check.py            # 73 项端到端核对（纯标准库，打运行中的服务）
│   └── verify_manifest.py      # 接收方 CLI：用 JSON/SHA256SUMS 清单核对 ZIP 内每个文件
├── tests/
│   ├── test_fair_scheduler.py  # 调度核心 10 项单测
│   └── test_handoff.py         # 单包转交 45 项集成测试（途中转交/幂等/留一包/名额共享）
├── samples/                     # 随仓样例包（约 0.9MB）+ *.faults.json 侧车 + README
├── docs/
│   ├── TEST_RESULTS.md         # 实测报告（含命令、数据、缺陷修复记录）
│   └── evidence/               # 原始测试日志与 compose config 输出
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── Makefile
├── .dockerignore
└── .gitignore
```

运行期 `data/`（上传包、落盘清单）与 `.venv/`、`__pycache__/` 均已 gitignore。

## 快速开始

### 方式一：Docker Compose（推荐）

```bash
# 在仓库根目录
docker compose up --build
# 浏览器打开 http://localhost:8000
```

- 容器内 gunicorn 以 **单 worker + 8 线程** 运行（批次状态在进程内存，
  不能用多 worker，Compose/Dockerfile 已固定 `-w 1`）；
- `./samples` 只读挂载到 `/app/samples`，首次启动即可看到 5 个样包，
  其中 beta/gamma/epsilon 带「首次读失败」标记；
- 上传的 ZIP 与生成的清单写入命名卷 `zip-sha256-batch-data`（容器内 `/data`）；
- 健康检查：`GET /healthz`。

停止：`docker compose down`（加 `-v` 会删除数据卷）。

> 本交付环境的沙箱无 Docker daemon，未能在此实际 `compose up`；
> Compose 配置已用 compose v2.30.3 `config` 校验通过，容器启动命令已用
> 同款 gunicorn 参数在 venv 实测。详见文末「未完成项」与
> [`docs/TEST_RESULTS.md`](docs/TEST_RESULTS.md)。

### 方式二：本地 venv 直接运行

```bash
python3 -m venv .venv --without-pip        # 若系统 python3-venv 带 ensurepip 可省略 --without-pip
curl -sSL https://bootstrap.pypa.io/get-pip.py -o /tmp/get-pip.py
.venv/bin/python -I /tmp/get-pip.py -q
.venv/bin/pip install -r requirements.txt

python3 scripts/make_samples.py             # 生成 samples/（仓库已附带，可跳过）
.venv/bin/python -m app.server             # 默认 0.0.0.0:8000，PORT 可改
# 或生产入口：
.venv/bin/gunicorn -w 1 --threads 8 --worker-class gthread -b 0.0.0.0:8000 app.server:app
```

也可以 `make venv / make samples / make run / make check / make test-scheduler / make e2e`。

## 页面使用流程

1. 打开首页，在「① 选择要核对的本地 ZIP 样包」表格勾选包
   （默认全选合法样例）；带橙色 `首次读失败：<条目>` 标记的包会在首跑时
   让指定文件失败。也可点「上传 ZIP 包」加入任意本地 ZIP。
2. 可选填「演示读取延迟 ms」（默认 0；设 300 可在日志/时间上直观看到并行）。
3. 点「② 开始批量生成清单」，进入「② 批次处理进度」：
   - 顶部统计（总数/完成/计算中/待算/失败）、总进度条、**两个执行名额灯**、
     批次状态横幅；
   - 每个包一张卡片：头部是包名、状态徽标、包进度；表格逐文件显示
     路径、大小、状态、SHA-256（截断显示，点击复制完整值）、尝试次数、
     失败原因；失败行可点「补算此文件」；
   - 包底部「♻️ 补算失败项 (n)」只重算该包失败文件；
     全部齐备后出现「⬇️ 下载清单 JSON」与「⬇️ SHA256SUMS」；
   - 「📤 转交给另一组」把该包单独移到新接手批次，成功后页面展示
     接手链接（可复制/直接打开），重复点击始终返回同一个新批次；
   - 顶部「♻️ 全部补算失败项」跨包重算；「🧾 调度与事件日志」可查看
     派工/完成/失败/补算/转交/清单就绪事件与派工序号。
4. 刷新页面可用 `?batch=<batch_id>` 恢复查看当前进程内批次。

## HTTP API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 + 调度器名额统计 |
| GET | `/api/config` | 名额数、样例/数据目录、上传上限 |
| GET | `/api/samples` | 扫描样例目录：ref、大小、文件数、故障目标 |
| GET | `/api/uploads` | 已上传包列表 |
| POST | `/api/uploads` | multipart 字段 `file` 上传 ZIP（校验合法性，≤512MiB）→ `{ref:"upload:<id>",name,size_bytes}` |
| POST | `/api/batches` | `{packages:[{ref, faults?:[...]}], slow_ms?:int}` 创建批次并立即派工，返回完整快照（201） |
| GET | `/api/batches/<id>` | 批次全量状态（包/文件/计数/事件/调度统计） |
| POST | `/api/batches/<id>/retry-failed` | 整批补算所有失败项 |
| POST | `/api/batches/<id>/packages/<pid>/retry` | 补算某包全部失败项 |
| POST | `/api/batches/<id>/packages/<pid>/items/<iid>/retry` | 补算单个失败项（非 failed → 409） |
| POST | `/api/batches/<id>/packages/<pid>/transfer` | 把该包单独转交到新接手批次（幂等：首次 201、重复 200）；原批仅剩此包 → 409；返回 `new_batch_id`、`handover_url`、`rehomed_tasks` |
| GET | `/api/batches/<id>/packages/<pid>/manifest?format=json\|text` | 下载清单；未齐套 → 409 |

`ref` 取值：`sample:<samples 目录下的文件名>` 或 `upload:<上传返回的 id>`。
所有错误返回 JSON `{"error": ...}` 与合适状态码（400/404/409/413/500）。

清单 JSON 结构：

```json
{
  "manifest_version": "1.0",
  "algorithm": "SHA-256",
  "package_name": "pkg-beta.zip",
  "package_ref": "sample:pkg-beta.zip",
  "zip_size_bytes": 51091,
  "generated_at_utc": "2026-12-01T13:20:00Z",
  "file_count": 4,
  "files": [
    {"path": "data/records.csv", "size_bytes": 189360, "sha256": "068bb5c7…"}
  ]
}
```

文本格式即标准 `sha256sum` 行：`<sha256>  <ZIP 内路径>`，可直接
`sha256sum -c pkg-beta.SHA256SUMS`（需先按清单路径解压，或用接收方工具核对）。

### 接收方离线核对（可选 CLI）

接收方拿到 ZIP 与平台导出的清单后，可不启动网页直接核对（同样流式读 ZIP、
不解压）：

```bash
python scripts/verify_manifest.py 交接包.zip pkg-beta.manifest.json     # JSON 清单
python scripts/verify_manifest.py 交接包.zip pkg-beta.SHA256SUMS        # 文本清单
# 全部一致退出码 0；任一哈希不匹配/缺失退出码 1（已实测：篡改一个哈希即 MISMATCH）
```

## 调度设计要点（为什么能满足两条并行要求）

- **名额即线程数**：`FairQueue` 不使用“每任务一线程”，而是固定 2 个
  daemon worker 循环 `acquire → 哈希 → release`；同时在跑的哈希任务至多 2。
- **公平派工**：每个包一个 FIFO `deque`，包按注册顺序进入 `_order`，
  游标 `_rr` 每次选中一个非空队列后前进到下一包。多包并存时派工在包间
  交替；只有一个非空队列时两个 worker 都从该队列取任务，自然形成
  “单包两文件并行”。
- **状态与观测**：文件项状态机 `pending → running → done/failed`；
  队列在派工瞬间写入全局递增 `dispatch_seq`、worker 编号、当时占用名额，
  worker 回写到 FileItem；另有 `started_ms/finished_ms` 供重叠分析。
- **失败不拖垮批次**：单个文件读取异常只标记该项 failed 并记录
  `类型: 消息`，worker 继续处理后续任务；故障注入与真实读取异常走同一条
  捕获路径，因此补算逻辑对两类失败完全一致。
- **补算不重算**：重试端点只挑选 `status==failed` 的项重新入队并清空
  当次错误/计时；done 项无任何写操作，摘要天然保留。

## 单包转交（handoff）语义与实现

批次处理过程中，可把任意一个 ZIP 包单独转交给另一组。后端方法
`BatchManager.transfer_package`（`app/core.py`）与端点
`POST /api/batches/<id>/packages/<pid>/transfer` 保证以下语义：

| 需求 | 实现方式 |
| --- | --- |
| 选中的 ZIP 单独移到**新批次**，给出接手人可打开的链接 | 每次转交新建一个独立 `Batch`（`source_batch_id` 回指来源批），返回 `new_batch_id` 与 `handover_url=/?batch=<新批>`；页面刷新即可用该链接打开接手批，包卡片标注「转交接手自 …」 |
| 原批至少留一包 | 源批次只剩该包时抛 `PermissionError` → HTTP **409**（`code=BATCH_MUST_KEEP_ONE`），任何状态改动前拒绝，失败仍由原批处理 |
| 保留已有摘要和失败状态 | 迁移的是**同一个 `Package` 对象及其全部 `FileItem`**：done 项的 `sha256`、failed 项的 `error/last_error/attempts/fault_triggered` 均不触碰；测试按 item id 逐项比对前后完全一致 |
| 正在读的文件继续算 | 已被 worker 取走的任务不在队列里；`BatchManager` 维护包级索引 `_package_index/_package_batch_index`，worker 每次按**包 id 的当前归属**定位批次，在跑文件读完直接落到接手批，不中断、不重派（实测 attempts 全为 1） |
| 待派文件与已受理补算随包转交 | `FairQueue.rehome` 把旧包 deque 中**尚未派工**的任务（待派 + 补算重入队项）整体搬到新包 deque，并改写 `Task.batch_id`；任务一一移动、不新增不复制，转交本身**不重复派工** |
| 其余包照常处理 | 只动被转交的包；源批其他包的队列、状态、计数不受影响 |
| 新旧批共用两个名额 | 两批挂在同一个全局 `FairQueue` 与同一对 worker 线程上，转交前后 `max_slots=2` 不变，实测全局并发峰值始终 ≤ 2 |
| 转交成功后原批不再统计这份包 | 包从 `source_batch.packages` 删除，`Batch.counts()` 只统计当前批次内的包；E2E 断言原批 `total` 立即减少 |
| 接手人从新批补算并下载清单 | 接手批页面具备同样的补算按钮与清单闸门；补算成功后 JSON / `SHA256SUMS` 均从新批端点下载 |
| 重复转交同一包返回同一个新批次 | `BatchManager._transfers[package_id]` 记录已生成的接手批；重复请求（含并发双击）走幂等路径返回同一 id（首次 201、后续 200，`idempotent=true`，`rehomed_tasks=0`），实测并发双击只建一个新批 |
| 失败时仍由原批处理 | 所有前置校验（批次/包存在 404、留一包 409）都在任何状态变更之前抛出；异常路径不搬迁、不入队、不改索引 |

双侧均写审计事件：源批 `package_transferred_out`、接手批
`package_transferred_in` 与 `batch_created(via=handoff)`，页面事件日志可见。

## 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `SAMPLES_DIR` | `<仓库>/samples` | 样例 ZIP 目录（Compose 中为 `/app/samples` 并只读挂载） |
| `DATA_DIR` | `<仓库>/data` | 上传保存与清单落盘目录（Compose 中为 `/data` 命名卷） |
| `HOST` / `PORT` | `0.0.0.0` / `8000` | `python -m app.server` 监听地址；gunicorn 命令固定 8000 |
| `HASH_SLOW_MS` | `0` | 服务端默认演示延迟；建批请求显式传 `slow_ms` 时以请求为准 |

## 交付前核对与复测命令

```bash
.venv/bin/python -m py_compile app/*.py scripts/*.py tests/*.py
.venv/bin/python tests/test_fair_scheduler.py                 # 10/10
.venv/bin/python tests/test_handoff.py                        # 45/45（转交语义）
# 启动服务后：
BASE_URL=http://127.0.0.1:8000 .venv/bin/python scripts/e2e_check.py   # 111/111
/tmp/docker-compose -f docker-compose.yml config             # 配置校验（或 docker compose config）
```

实测数据、日志与交叉核对见 [`docs/TEST_RESULTS.md`](docs/TEST_RESULTS.md)
与 [`docs/evidence/`](docs/evidence)。

## 未完成项与已知限制

1. **本沙箱未实际运行 `docker compose up --build`**：环境无 Docker daemon、
   无 root、禁止用户命名空间，且本次环境中连 `docker`/`docker-compose`
   二进制都不存在，无法执行 `compose config` 校验。已完成的替代验证：
   `Dockerfile` 依赖按 `requirements.txt` 锁定版本在 Python 3.11 venv 安装；
   Docker 的启动命令（gunicorn 单 worker/gthread/0.0.0.0:8000）已在本机原样
   冒烟并跑通全部 111 项 E2E。本次未改动 `Dockerfile`/`docker-compose.yml`，
   上一轮已通过官方 compose v2 `config` 校验（见 `docs/evidence/`）。
   在有 Docker 的机器上建议首次执行 `docker compose up --build` 做一次确认。
2. **批次状态为进程内存态**：服务重启后批次/文件状态清空（已落盘的清单
   JSON 与 `data/uploads` 文件仍在，但页面不恢复历史批次）；页面支持
   `?batch=` 仅在同一进程生命周期内恢复。未做 SQLite/持久化与历史列表。
3. **单进程约束**：内存调度器要求 gunicorn ` -w 1`（已在 Dockerfile/
   compose 固定）；若未来要多副本/多 worker，需要把队列与状态外置
   （如 Redis + 集中调度）或改为单 leader 调度。
4. **无鉴权/多用户隔离**：定位为发布员内网工具，未加登录与权限；
   任何能访问 8000 端口的人都可上传/建批/下载清单。生产部署应置于
   反向代理与访问控制之后。
5. **清单只覆盖 ZIP 内文件的内容哈希**，未额外计算 ZIP 容器自身的
   SHA-256/签名，也未做 ZIP 解压安全沙箱（本实现不落盘解压，风险较低；
   上传大小上限 512MiB，哈希分块、内存占用平稳）。
6. 前端为轮询（1s）而非 SSE/WebSocket；文件量极大（数千项）时
   快照 JSON 会随轮询重复传输，可按需改为增量/SSE。
7. 转交关系（来源批/接手批/幂等记录）与批次一样保存在进程内存中，
   服务重启后同样丢失；转交只支持“源批 → 一个接手批”的单跳模型，
   接手批内的包可继续补算/下载，但未实现把接手批再转回或多级流转。
8. 未提交 git commit（按约定仅在明确要求时提交）；全部改动目前在
   `main` 工作区，可随时 review 或提交。
