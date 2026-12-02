# 样例 ZIP 包

这些包由 `../scripts/make_samples.py` 用固定种子确定性生成
（重复运行字节一致，便于核对 SHA-256）。Docker Compose 会把本目录
只读挂载到容器 `/app/samples`，Flask 页首的样包列表即扫描此处的 `*.zip`。

重新生成：

```bash
.venv/bin/python scripts/make_samples.py        # 本地
# 或在仓库根目录：make samples
```

| 包 | 文件数 | 内容要点 | 首次读取故障注入 |
| --- | --- | --- | --- |
| `pkg-alpha.zip` | 5 | README、升级指南、配置、512KiB 二进制 `bin/tool.bin`、旧清单 JSON | 无 |
| `pkg-beta.zip` | 4 | README、`data/records.csv`（4000 行 CSV）、SVG、部署脚本 | `data/records.csv` |
| `pkg-gamma.zip` | 3 | README、256KiB 固件 `bin/firmware.bin`、刷写说明 | `bin/firmware.bin` |
| `pkg-delta-many.zip` | 8 | `parts/file-01..08.txt`（各约 20KB） | 无（用于验证单包两名额并行） |
| `pkg-epsilon-utf8.zip` | 6 | 中文/空格路径：`报告/升级说明.txt`、`报告/核对清单.md`、`assets/图标.svg`、`data/统计 摘要.json`、日志 | `报告/升级说明.txt` |

## 故障注入侧车约定

每个可注入故障的包旁边有一个同名侧车文件，例如：

```
pkg-beta.zip
pkg-beta.zip.faults.json      # 注意文件名是 <zip 文件名> + .faults.json
```

侧车格式：

```json
{
  "version": 1,
  "generator": "scripts/make_samples.py",
  "fail_first_read": ["data/records.csv"],
  "note": "指定条目首次读取时由应用注入一次失败；补算后成功。"
}
```

规则：

- `fail_first_read` 中的路径必须与 ZIP 内条目名**完全一致**（区分大小写、
  含目录前缀）；不存在的条目会被忽略。
- 应用在 worker 读取该条目解压流的**第一次 `read`** 时抛出
  `InjectedReadError`（页面显示“读取失败”及原因，文件状态为 failed）。
- 故障只触发一次并在文件项上置 `fault_triggered`；对失败文件执行
  “补算”后，新的读取尝试正常完成并得到真实 SHA-256。
- 上传的 ZIP 没有侧车时，也可在 `POST /api/batches` 的选择项里传
  `"faults": ["条目路径"]` 达到同样效果（E2E F 组已覆盖）。

> 这些 ZIP 是我们自己生成的测试数据；应用始终通过 `zipfile` 流式读取
> 包内条目并分块哈希，**不会把 ZIP 解压到磁盘**，因此条目中的路径
> （即使含 `../`）也不会触发文件系统写入。
