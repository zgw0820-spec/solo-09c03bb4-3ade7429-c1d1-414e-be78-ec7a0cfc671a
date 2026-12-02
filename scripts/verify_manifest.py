#!/usr/bin/env python3
"""接收方核对工具：用清单核对 ZIP 内每个文件的 SHA-256。

支持两种清单（都直接从 ZIP 内读取条目流计算，不需要解压到磁盘）：

1. 本平台导出的 JSON 清单（``*.manifest.json``，含 ``files[].path/sha256``）；
2. 标准 ``sha256sum`` 文本（``*.SHA256SUMS``，每行 ``<hash>  <zip 内路径>``）。

用法：
    python scripts/verify_manifest.py <package.zip> <manifest.json|SHA256SUMS>

退出码：全部一致 0；存在不匹配/缺失/无法读取 1；用法或文件错误 2。
"""

from __future__ import annotations

import hashlib
import json
import sys
import zipfile
from pathlib import Path

CHUNK = 1 << 20


def hash_entry(zf: zipfile.ZipFile, name: str) -> str:
    h = hashlib.sha256()
    with zf.open(name) as f:
        while True:
            chunk = f.read(CHUNK)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def load_expectations(manifest_path: Path) -> list[tuple[str, str]]:
    """返回 [(zip 内路径, 期望 sha256)]。"""
    text = manifest_path.read_text(encoding="utf-8")
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        data = None
    if isinstance(data, dict) and isinstance(data.get("files"), list):
        out: list[tuple[str, str]] = []
        for f in data["files"]:
            path = str(f["path"])
            digest = str(f["sha256"]).strip().lower()
            out.append((path, digest))
        return out
    # 文本格式：<64 hex>  路径（两个空格，sha256sum 风格）
    out = []
    for line in text.splitlines():
        line = line.rstrip("\n")
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if len(line) < 66:
            continue
        digest, sep, path = line[:64], line[64:66], line[66:]
        if sep not in ("  ", " *"):
            # 兼容单空格/制表符
            parts = line.split(None, 1)
            if len(parts) != 2:
                continue
            digest, path = parts[0], parts[1]
        out.append((path.strip().lstrip("./"), digest.strip().lower()))
    if not out:
        raise ValueError("无法从清单中解析出任何 SHA-256 条目")
    return out


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    zip_path = Path(argv[1])
    manifest_path = Path(argv[2])
    if not zip_path.is_file():
        print(f"[ERROR] ZIP 不存在：{zip_path}")
        return 2
    if not manifest_path.is_file():
        print(f"[ERROR] 清单不存在：{manifest_path}")
        return 2

    try:
        expected = load_expectations(manifest_path)
    except (OSError, ValueError, KeyError) as exc:
        print(f"[ERROR] 解析清单失败：{exc}")
        return 2

    ok = bad = missing = 0
    with zipfile.ZipFile(zip_path) as zf:
        names = set(zf.namelist())
        print(f"核对 {zip_path.name}  vs  {manifest_path.name}（{len(expected)} 条）")
        for path, want in expected:
            if path not in names:
                missing += 1
                print(f"  MISSING  {path}（ZIP 中无此条目）")
                continue
            try:
                got = hash_entry(zf, path)
            except Exception as exc:
                bad += 1
                print(f"  READ-ERR {path}：{type(exc).__name__}: {exc}")
                continue
            if got == want:
                ok += 1
                print(f"  OK       {path}  {got[:16]}…")
            else:
                bad += 1
                print(f"  MISMATCH {path}")
                print(f"           清单: {want}")
                print(f"           实算: {got}")

    print("-" * 60)
    print(f"结果：{ok} 一致，{bad} 不一致/读取错误，{missing} 缺失，共 {len(expected)} 条")
    if bad or missing:
        print("核对未通过：请勿接收该交接包。")
        return 1
    print("核对通过：ZIP 内每个文件的 SHA-256 均与清单一致。")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
