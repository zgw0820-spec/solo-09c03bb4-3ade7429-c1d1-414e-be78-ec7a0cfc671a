#!/usr/bin/env python3
"""生成批处理页使用的本地 ZIP 样包。

产物（默认写入仓库根目录的 ``samples/``）：

* ``pkg-alpha.zip``        5 个常规文件（含 512KiB 二进制），无故障注入；
* ``pkg-beta.zip``         4 个文件，侧车声明 ``data/records.csv`` 首次读取失败；
* ``pkg-gamma.zip``        3 个文件，侧车声明 ``bin/firmware.bin`` 首次读取失败；
* ``pkg-delta-many.zip``   8 个小文件，用于验证“单包也能两个文件并行”；
* ``pkg-epsilon-utf8.zip`` 6 个文件，含中文/空格路径，故障注入在中文条目上。

故障约定：``<zip 文件名>.faults.json`` 与 ZIP 同目录，内容为
``{"fail_first_read": ["ZIP 内条目路径", ...]}``。应用只会在第一次读取
这些条目时注入一次失败，补算时恢复正常。

所有内容由固定种子生成，重复运行得到相同字节，便于核对哈希。
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import random
import sys
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT = REPO_ROOT / "samples"
SEED = 20261201


def text_blob(seed: int, lines: int, prefix: str) -> bytes:
    rnd = random.Random(seed)
    buf = io.StringIO()
    buf.write(f"# {prefix} generated sample content (seed={seed})\n")
    for i in range(lines):
        buf.write(f"line {i:05d} | " + ("x" * rnd.randint(20, 80)) + f" | {rnd.randint(0, 10**9)}\n")
    return buf.getvalue().encode("utf-8")


def binary_blob(seed: int, size: int) -> bytes:
    rnd = random.Random(seed)
    # 分块生成，避免一次性构造过大的随机串
    out = bytearray()
    while len(out) < size:
        chunk = bytes(rnd.randrange(256) for _ in range(min(65536, size - len(out))))
        out.extend(chunk)
    return bytes(out)


def csv_blob(rows: int) -> bytes:
    rnd = random.Random(SEED + 7)
    buf = io.StringIO()
    buf.write("id,timestamp,region,value,note\n")
    for i in range(rows):
        buf.write(
            f"{i:06d},2026-12-01T{i % 24:02d}:{i % 60:02d}:{i % 60:02d},"
            f"region-{rnd.randint(0, 7)},{rnd.uniform(0, 1000):.4f},"
            f"sample row {i}\n"
        )
    return buf.getvalue().encode("utf-8")


def svg_blob() -> bytes:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<svg xmlns="http://www.w3.org/2000/svg" width="64" height="64">'
        '<circle cx="32" cy="32" r="28" fill="#2456d6"/>'
        '<text x="32" y="38" text-anchor="middle" fill="#fff" font-size="22">ZIP</text>'
        "</svg>\n"
    ).encode("utf-8")


def build_package(out_dir: Path, zip_name: str, files: dict[str, bytes],
                  faults: list[str] | None = None) -> dict[str, str]:
    zip_path = out_dir / zip_name
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        for name, data in files.items():
            # ZipInfo 显式指定日期，保证可复现；非 ASCII 名由 zipfile 自动打 UTF-8 标志
            info = zipfile.ZipInfo(filename=name, date_time=(2026, 12, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3  # Unix
            zf.writestr(info, data)
    if faults is not None:
        sidecar = out_dir / (zip_name + ".faults.json")
        sidecar.write_text(
            json.dumps(
                {
                    "version": 1,
                    "generator": "scripts/make_samples.py",
                    "fail_first_read": faults,
                    "note": "指定条目首次读取时由应用注入一次失败；补算后成功。",
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
    expected = {name: hashlib.sha256(data).hexdigest() for name, data in files.items()}
    return {"zip": zip_name, "path": str(zip_path), "files": expected}


def main() -> int:
    parser = argparse.ArgumentParser(description="生成 ZIP SHA-256 批处理样例包")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help="输出目录（默认 samples/）")
    args = parser.parse_args()
    out_dir = args.out.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    results = []

    # 1) alpha：常规多类型文件
    results.append(build_package(out_dir, "pkg-alpha.zip", {
        "README.md": ("# pkg-alpha 升级样包\n\n这是一个常规交接样包，所有文件均可正常读取。\n"
                      "接收方应逐文件核对 SHA-256。\n").encode("utf-8"),
        "docs/upgrade-guide.txt": text_blob(101, 120, "upgrade-guide"),
        "config/app.conf": ("# 应用配置样例\nhost=0.0.0.0\nport=8000\nworkers=1\n"
                            "sha_algorithm=SHA-256\n").encode("utf-8"),
        "bin/tool.bin": binary_blob(102, 512 * 1024),
        "data/prev-manifest.json": json.dumps(
            {"package": "pkg-alpha", "version": 1, "note": "上一版清单（样例）"},
            ensure_ascii=False, indent=2,
        ).encode("utf-8"),
    }))

    # 2) beta：CSV 首次读取失败
    results.append(build_package(out_dir, "pkg-beta.zip", {
        "README.txt": ("pkg-beta：data/records.csv 被配置为首次读取失败。\n"
                       "首次批量计算时该文件应标红；对其执行补算后应得到正确摘要。\n").encode("utf-8"),
        "data/records.csv": csv_blob(4000),
        "assets/logo.svg": svg_blob(),
        "scripts/deploy.sh": ("#!/bin/sh\nset -e\n# 样例部署脚本\necho deploy pkg-beta\n").encode("utf-8"),
    }, faults=["data/records.csv"]))

    # 3) gamma：固件二进制首次读取失败
    results.append(build_package(out_dir, "pkg-gamma.zip", {
        "README.md": "# pkg-gamma\n\nbin/firmware.bin 为故障注入目标（首次读取失败）。\n".encode("utf-8"),
        "bin/firmware.bin": binary_blob(203, 256 * 1024),
        "flash-notes.txt": text_blob(204, 60, "flash-notes"),
    }, faults=["bin/firmware.bin"]))

    # 4) delta：8 个小文件，单包并发验证
    delta_files = {}
    for i in range(1, 9):
        delta_files[f"parts/file-{i:02d}.txt"] = text_blob(
            300 + i, 260, f"delta-part-{i:02d}"
        )
    results.append(build_package(out_dir, "pkg-delta-many.zip", delta_files))

    # 5) epsilon：中文/空格路径 + 中文故障目标
    results.append(build_package(out_dir, "pkg-epsilon-utf8.zip", {
        "README.md": "# pkg-epsilon 中文路径样例\n".encode("utf-8"),
        "报告/升级说明.txt": text_blob(401, 80, "升级说明"),
        "报告/核对清单.md": "# 核对清单\n\n- [ ] 每个文件 SHA-256\n".encode("utf-8"),
        "assets/图标.svg": svg_blob().replace(b"ZIP", "图".encode("utf-8")),
        "data/统计 摘要.json": json.dumps({"rows": 123, "空格": "路径也应被正确哈希"},
                                        ensure_ascii=False).encode("utf-8"),
        "logs/2026-12-01.log": text_blob(402, 200, "daily-log"),
    }, faults=["报告/升级说明.txt"]))

    print(f"已在 {out_dir} 生成 {len(results)} 个样包：")
    for r in results:
        print(f"  - {r['zip']}  ({len(r['files'])} files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
