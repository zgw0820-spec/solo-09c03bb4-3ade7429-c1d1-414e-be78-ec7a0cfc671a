#!/usr/bin/env python3
"""端到端核对：对正在运行的 Flask 服务跑完整业务场景。

用法：
    .venv/bin/python scripts/e2e_check.py [BASE_URL]

默认 BASE_URL=http://127.0.0.1:8000。仅使用标准库。
覆盖：
  A. 样包列表与故障侧车发现；
  B. 两包同时等待时的跨包轮询派工 + 跨包时间重叠 + 名额上限 2；
  C. 单包 8 文件时两个名额同时算两个文件（时间重叠 + 耗时）；
  D. 指定文件首次读取失败 → 清单 409 闸门；
  E. 包级/单文件/整批补算：只重算失败项，已算摘要原样保留，补算后清单可下载且哈希独立复核一致；
  F. 上传 ZIP + 显式故障注入 + 整批补算；
  G. 页面与错误路径；
  H. 含目录条目的 ZIP 只哈希真实文件；
  I. 读取途中转交：在跑继续算、待派随包走、不重复派工、原批移除统计、
     接手批下载清单、重复转交幂等返回同一新批次；
  J. 失败项/已算摘要随包转交，接手人在新批补算并下载；原批留一包保护
     （409）与不存在资源 404。
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import sys
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLES_DIR = REPO_ROOT / "samples"
BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")

PASS = 0
FAIL = 0
TIMINGS: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


# ---------------------------------------------------------------- HTTP helpers
def http(method: str, path: str, body: Any = None, raw: bytes | None = None,
         content_type: str = "application/json", expect_status: int | None = None
         ) -> tuple[int, Any, dict[str, str]]:
    url = BASE_URL + path
    data: bytes | None = None
    headers = {"Accept": "application/json"}
    if raw is not None:
        data = raw
        headers["Content-Type"] = content_type
    elif body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            payload = resp.read()
            status = resp.status
            hdrs = {k: v for k, v in resp.headers.items()}
    except urllib.error.HTTPError as exc:
        payload = exc.read()
        status = exc.code
        hdrs = {k: v for k, v in (exc.headers.items() if exc.headers else [])}
    parsed: Any
    try:
        parsed = json.loads(payload.decode("utf-8")) if payload else None
    except (json.JSONDecodeError, UnicodeDecodeError):
        parsed = payload  # 文本清单等
    if expect_status is not None:
        check(f"HTTP {method} {path} -> {expect_status}", status == expect_status,
              f"got {status}: {str(parsed)[:200]}")
    return status, parsed, hdrs


def wait_health(timeout: float = 20) -> None:
    deadline = time.monotonic() + timeout
    last = ""
    while time.monotonic() < deadline:
        try:
            status, data, _ = http("GET", "/healthz")
            if status == 200 and isinstance(data, dict) and data.get("ok"):
                print(f"服务已就绪：{BASE_URL}（max_slots={data['scheduler']['max_slots']}）")
                return
            last = str(data)
        except Exception as exc:  # 服务还没起来
            last = repr(exc)
        time.sleep(0.3)
    raise RuntimeError(f"服务在 {timeout}s 内未就绪：{last}")


def wait_batch(batch_id: str, timeout: float = 60) -> dict[str, Any]:
    """轮询直到批次不再有 pending/running（终态 completed 或 needs_retry）。"""
    deadline = time.monotonic() + timeout
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        status, data, _ = http("GET", f"/api/batches/{batch_id}")
        assert status == 200, f"查询批次失败 {status}: {data}"
        last = data
        if last["status"] in ("completed", "needs_retry"):
            return last
        time.sleep(0.15)
    raise AssertionError(f"批次 {batch_id} 未在 {timeout}s 内到达终态，最后状态：{last.get('status')}")


def find_pkg(batch: dict[str, Any], name_substr: str) -> dict[str, Any]:
    for p in batch["packages"]:
        if name_substr in p["name"]:
            return p
    raise KeyError(name_substr)


def upload_zip(zip_bytes: bytes, filename: str) -> dict[str, Any]:
    """以 multipart 上传 ZIP 字节，返回服务端 package 描述。"""
    boundary = "----e2eBoundary" + hashlib.sha1(os.urandom(16)).hexdigest()
    body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        f"Content-Type: application/zip\r\n\r\n"
    ).encode() + zip_bytes + f"\r\n--{boundary}--\r\n".encode()
    st, resp, _ = http("POST", "/api/uploads", raw=body,
                       content_type=f"multipart/form-data; boundary={boundary}",
                       expect_status=201)
    return resp["package"]


def make_zip_with_dir_entry() -> bytes:
    """构造一个显式包含目录条目 ``dir/`` 的 ZIP（真实打包工具常见）。"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(zipfile.ZipInfo("dir/", date_time=(2026, 12, 1, 0, 0, 0)), b"")
        zf.writestr("dir/a.txt", b"hello directory-entry zip\n")
        zf.writestr("root.txt", b"root file\n")
    return buf.getvalue()


# ------------------------------------------------------- independent hashing
def expected_hashes(zip_name: str) -> dict[str, str]:
    path = SAMPLES_DIR / zip_name
    out: dict[str, str] = {}
    with zipfile.ZipFile(path) as zf:
        for info in zf.infolist():
            if info.is_dir():
                continue
            h = hashlib.sha256()
            with zf.open(info) as f:
                while True:
                    chunk = f.read(1 << 20)
                    if not chunk:
                        break
                    h.update(chunk)
            out[info.filename] = h.hexdigest()
    return out


def intervals_overlap_count(items: list[dict[str, Any]]) -> int:
    """返回状态时间区间两两重叠的对数（仅统计有起止时间的项）。"""
    iv = [(it["started_ms"], it["finished_ms"]) for it in items
          if it.get("started_ms") and it.get("finished_ms")]
    pairs = 0
    for i in range(len(iv)):
        for j in range(i + 1, len(iv)):
            s1, e1 = iv[i]
            s2, e2 = iv[j]
            if s1 < e2 and s2 < e1:
                pairs += 1
    return pairs


def max_concurrency(items: list[dict[str, Any]]) -> int:
    events: list[tuple[int, int]] = []
    for it in items:
        if it.get("started_ms") and it.get("finished_ms"):
            events.append((it["started_ms"], +1))
            events.append((it["finished_ms"], -1))
    events.sort(key=lambda x: (x[0], x[1]))  # 同刻先结束后开始（保守）
    cur = peak = 0
    for _t, delta in events:
        cur += delta
        peak = max(peak, cur)
    return peak


# ------------------------------------------------------------------- scenarios
def scenario_library() -> dict[str, Any]:
    print("\n[A] 样包列表与故障侧车")
    status, data, _ = http("GET", "/api/samples", expect_status=200)
    samples = {s["name"]: s for s in data["samples"]}
    for name in ["pkg-alpha.zip", "pkg-beta.zip", "pkg-gamma.zip",
                 "pkg-delta-many.zip", "pkg-epsilon-utf8.zip"]:
        check(f"样包存在 {name}", name in samples, f"keys={list(samples)}")
    check("beta 故障目标=data/records.csv",
          samples.get("pkg-beta.zip", {}).get("faults") == ["data/records.csv"],
          str(samples.get("pkg-beta.zip", {}).get("faults")))
    check("gamma 故障目标=bin/firmware.bin",
          samples.get("pkg-gamma.zip", {}).get("faults") == ["bin/firmware.bin"])
    check("epsilon 故障目标=中文路径",
          samples.get("pkg-epsilon-utf8.zip", {}).get("faults") == ["报告/升级说明.txt"])
    check("delta 有 8 个条目", samples.get("pkg-delta-many.zip", {}).get("entry_count") == 8)

    status, page, _ = http("GET", "/")
    check("首页 HTML 可访问且含批处理台标识",
          status == 200 and isinstance(page, bytes) and "SHA-256".encode() in page
          and "packageList".encode() in page)
    return samples


def scenario_fair_two_packages() -> None:
    print("\n[B] 两包同时等待：跨包轮询派工 + 跨包并行（slow_ms=300）")
    t0 = time.monotonic()
    status, batch, _ = http("POST", "/api/batches", {
        "packages": [{"ref": "sample:pkg-delta-many.zip"},
                     {"ref": "sample:pkg-beta.zip"}],
        "slow_ms": 300,
    }, expect_status=201)
    bid = batch["id"]
    final = wait_batch(bid, timeout=60)
    wall = time.monotonic() - t0
    TIMINGS.append(f"B 两包轮询批次（12 文件, slow=300ms）端到端 {wall:.2f}s")

    d = find_pkg(final, "delta-many")
    b = find_pkg(final, "beta")
    d_items = sorted(d["items"], key=lambda it: it["dispatch_seq"] or 0)
    b_items = sorted(b["items"], key=lambda it: it["dispatch_seq"] or 0)

    # 派工顺序（全局 dispatch_seq 排序），标出包归属
    seq_map = {}
    for it in d["items"]:
        if it["dispatch_seq"]:
            seq_map[it["dispatch_seq"]] = ("D", it["path"])
    for it in b["items"]:
        if it["dispatch_seq"]:
            seq_map[it["dispatch_seq"]] = ("B", it["path"])
    order = [seq_map[k][0] for k in sorted(seq_map)]
    print("    派工包序列:", "".join(order))

    check("两个包都被派工", set(order) == {"D", "B"}, str(order))
    transitions = sum(1 for i in range(1, len(order)) if order[i] != order[i - 1])
    check("派工在两包之间多次交替（≥6 次切换）", transitions >= 6, f"transitions={transitions}, order={order}")
    # B 的第一个任务不得晚于 D 的第 4 次派工之后才开始大量派工：
    b_seqs = sorted(it["dispatch_seq"] for it in b["items"] if it["dispatch_seq"])
    d_seqs = sorted(it["dispatch_seq"] for it in d["items"] if it["dispatch_seq"])
    if b_seqs and len(d_seqs) >= 4:
        check("B 的首个派工出现在 D 前 4 次派工之内", b_seqs[0] <= d_seqs[3],
              f"first_b={b_seqs[0]}, d_seqs={d_seqs}")
    else:
        check("派工序号完整（B/D 均有 dispatch_seq）", False,
              f"b_seqs={b_seqs}, d_seqs={d_seqs}")

    all_items = d["items"] + b["items"]
    peak = max_concurrency(all_items)
    check("全局并发峰值 ≤ 2（两个执行名额）", peak <= 2, f"peak={peak}")
    check("全局并发峰值达到 2", peak == 2, f"peak={peak}")

    # 跨包时间重叠：存在 D 与 B 的任务区间交叠
    cross_overlap = False
    for di in d["items"]:
        for bi in b["items"]:
            if di.get("started_ms") and bi.get("started_ms"):
                if di["started_ms"] < bi["finished_ms"] and bi["started_ms"] < di["finished_ms"]:
                    cross_overlap = True
    check("存在 delta 与 beta 两包文件同时计算的时间区间", cross_overlap)

    fault_items_b = [it for it in b["items"] if it["path"] == "data/records.csv"]
    check("beta 故障文件首次尝试失败",
          b["counts"]["failed"] == 1 and len(fault_items_b) == 1
          and fault_items_b[0]["status"] == "failed" and fault_items_b[0]["attempts"] == 1,
          str(b["counts"]))
    fault_item = fault_items_b[0]
    check("失败原因包含故障注入说明",
          "故障注入" in (fault_item.get("error") or ""), fault_item.get("error", ""))
    check("该故障项标记 fault_triggered", fault_item["fault_triggered"] is True)

    # 调度快照里名额从未超过 2（终态 active 应为 0）
    check("终态调度器 active_slots=0", final["scheduler"]["active_slots"] == 0,
          str(final["scheduler"]))


def scenario_single_package_parallel() -> None:
    print("\n[C] 单包 8 文件：两个名额同时算两个（slow_ms=300）")
    t0 = time.monotonic()
    status, batch, _ = http("POST", "/api/batches", {
        "packages": [{"ref": "sample:pkg-delta-many.zip"}],
        "slow_ms": 300,
    }, expect_status=201)
    bid = batch["id"]
    final = wait_batch(bid, timeout=60)
    wall = time.monotonic() - t0
    TIMINGS.append(f"C 单包 8 文件（slow=300ms）端到端 {wall:.2f}s；串行下界约 2.40s，两名额约 1.20s")
    pkg = find_pkg(final, "delta-many")
    check("单包 8 文件全部完成", pkg["counts"]["done"] == 8 and pkg["complete"], str(pkg["counts"]))
    overlap_pairs = intervals_overlap_count(pkg["items"])
    peak = max_concurrency(pkg["items"])
    check("包内存在并发重叠的文件对", overlap_pairs >= 1, f"overlap_pairs={overlap_pairs}")
    check("包内并发峰值=2", peak == 2, f"peak={peak}")
    check("耗时明显短于串行（< 2.0s）", wall < 2.0, f"wall={wall:.2f}s")
    # 哈希独立复核
    expected = expected_hashes("pkg-delta-many.zip")
    ok = all(it["sha256"] == expected[it["path"]] for it in pkg["items"])
    check("8 个摘要与独立计算一致", ok)


def scenario_retry_preserves_hashes() -> None:
    print("\n[D/E] beta 首次失败 → 清单闸门 → 包级补算 → 摘要保留 + 复核")
    status, batch, _ = http("POST", "/api/batches", {
        "packages": [{"ref": "sample:pkg-beta.zip"}],
        "slow_ms": 0,
    }, expect_status=201)
    bid = batch["id"]
    final = wait_batch(bid, timeout=30)
    pkg = find_pkg(final, "beta")
    check("首跑：恰好 1 个失败（records.csv）",
          pkg["counts"]["failed"] == 1 and pkg["counts"]["done"] == 3, str(pkg["counts"]))
    fault = next(it for it in pkg["items"] if it["path"] == "data/records.csv")
    check("失败项 attempts=1", fault["attempts"] == 1, str(fault["attempts"]))

    # 清单闸门：未齐套时下载必须 409
    st, _body, _h = http("GET", f"/api/batches/{bid}/packages/{pkg['id']}/manifest?format=json",
                         expect_status=409)

    # 快照已算摘要
    before = {it["id"]: it["sha256"] for it in pkg["items"] if it["status"] == "done"}

    # 包级补算
    st, resp, _ = http("POST", f"/api/batches/{bid}/packages/{pkg['id']}/retry",
                      expect_status=200)
    check("包级补算重新入队 1 项", resp.get("requeued") == 1, str(resp.get("requeued")))
    final2 = wait_batch(bid, timeout=30)
    pkg2 = find_pkg(final2, "beta")
    check("补算后整包齐备", pkg2["complete"] and pkg2["counts"]["done"] == 4, str(pkg2["counts"]))
    fault2 = next(it for it in pkg2["items"] if it["path"] == "data/records.csv")
    check("补算项 attempts=2 且得到摘要", fault2["attempts"] == 2 and bool(fault2["sha256"]),
          f"attempts={fault2['attempts']} sha={fault2['sha256']}")

    # 已算摘要原样保留（按 item id 比对）
    after = {it["id"]: it["sha256"] for it in pkg2["items"]}
    preserved = all(after.get(iid) == h for iid, h in before.items())
    check("3 个已完成文件的摘要在补算后完全保留", preserved,
          f"before={before} after={ {k: after[k] for k in before} }")

    expected = expected_hashes("pkg-beta.zip")
    all_match = all(it["sha256"] == expected[it["path"]] for it in pkg2["items"])
    check("补算后 4 个摘要全部与独立 SHA-256 一致", all_match)

    # 清单下载 JSON
    st, manifest, hdrs = http("GET", f"/api/batches/{bid}/packages/{pkg2['id']}/manifest?format=json",
                              expect_status=200)
    check("JSON 清单 content-type", "application/json" in hdrs.get("Content-Type", ""), hdrs.get("Content-Type", ""))
    check("清单 file_count=4 且算法 SHA-256",
          isinstance(manifest, dict) and manifest.get("file_count") == 4
          and manifest.get("algorithm") == "SHA-256", str(manifest)[:200])
    check("清单文件名含下载头", "attachment" in hdrs.get("Content-Disposition", ""),
          hdrs.get("Content-Disposition", ""))
    check("清单内哈希与独立计算一致",
          all(f["sha256"] == expected[f["path"]] for f in manifest["files"]))

    # 文本 SHA256SUMS
    st, text, _h = http("GET", f"/api/batches/{bid}/packages/{pkg2['id']}/manifest?format=text",
                        expect_status=200)
    text_str = text.decode("utf-8") if isinstance(text, bytes) else str(text)
    lines = [ln for ln in text_str.splitlines() if ln.strip()]
    check("SHA256SUMS 为 4 行且格式为 '<hash>  <path>'",
          len(lines) == 4 and all(len(ln.split("  ", 1)) == 2 for ln in lines), text_str[:200])
    check("SHA256SUMS 包含 records.csv 的正确哈希",
          f"{expected['data/records.csv']}  data/records.csv" in text_str)


def scenario_item_retry_gamma() -> None:
    print("\n[E2] gamma：逐文件补算单个失败项")
    status, batch, _ = http("POST", "/api/batches", {
        "packages": [{"ref": "sample:pkg-gamma.zip"}],
    }, expect_status=201)
    bid = batch["id"]
    final = wait_batch(bid, timeout=30)
    pkg = find_pkg(final, "gamma")
    failed = next(it for it in pkg["items"] if it["status"] == "failed")
    check("gamma 仅 firmware.bin 失败", failed["path"] == "bin/firmware.bin"
          and pkg["counts"]["failed"] == 1)

    st, resp, _ = http("POST",
                       f"/api/batches/{bid}/packages/{pkg['id']}/items/{failed['id']}/retry",
                       expect_status=200)
    check("单文件补算 requeued=1", resp.get("requeued") == 1)
    final2 = wait_batch(bid, timeout=30)
    pkg2 = find_pkg(final2, "gamma")
    check("逐文件补算后包齐备", pkg2["complete"], str(pkg2["counts"]))
    expected = expected_hashes("pkg-gamma.zip")
    check("gamma 全部摘要独立复核一致",
          all(it["sha256"] == expected[it["path"]] for it in pkg2["items"]))

    # 对已完成项再调补算应返回 409
    done_item = next(it for it in pkg2["items"] if it["status"] == "done")
    http("POST", f"/api/batches/{bid}/packages/{pkg2['id']}/items/{done_item['id']}/retry",
         expect_status=409)


def scenario_upload_and_retry_all() -> None:
    print("\n[F] 上传 ZIP + 显式故障 + 整批补算")
    zip_bytes = (SAMPLES_DIR / "pkg-alpha.zip").read_bytes()
    pkg_info = upload_zip(zip_bytes, "uploaded-alpha.zip")
    ref = pkg_info["ref"]
    check("上传返回 upload ref", ref.startswith("upload:"), str(pkg_info))
    check("上传保留原始文件名", pkg_info["name"] == "uploaded-alpha.zip")

    # 显式指定 README.md 首次读失败（上传包没有侧车）
    st, batch, _ = http("POST", "/api/batches", {
        "packages": [{"ref": ref, "faults": ["README.md"]}],
    }, expect_status=201)
    bid = batch["id"]
    final = wait_batch(bid, timeout=30)
    pkg = final["packages"][0]
    check("上传包按显式故障注入产生 1 个失败",
          pkg["counts"]["failed"] == 1
          and next(it for it in pkg["items"] if it["path"] == "README.md")["status"] == "failed",
          str(pkg["counts"]))

    st, resp, _ = http("POST", f"/api/batches/{bid}/retry-failed", expect_status=200)
    check("整批补算 requeued=1", resp.get("requeued") == 1)
    final2 = wait_batch(bid, timeout=30)
    check("整批补算后完成", final2["status"] == "completed"
          and final2["counts"]["done"] == 5, str(final2["counts"]))
    expected = expected_hashes("pkg-alpha.zip")
    check("上传包 5 个摘要独立复核一致",
          all(it["sha256"] == expected[it["path"]] for p in final2["packages"] for it in p["items"]))


def scenario_directory_entries() -> None:
    print("\n[H] 含目录条目的 ZIP：目录不计入文件，只哈希真实文件")
    zip_bytes = make_zip_with_dir_entry()
    pkg_info = upload_zip(zip_bytes, "with-dirs.zip")
    st, batch, _ = http("POST", "/api/batches", {
        "packages": [{"ref": pkg_info["ref"]}],
    }, expect_status=201)
    final = wait_batch(batch["id"], timeout=30)
    pkg = final["packages"][0]
    paths = [it["path"] for it in pkg["items"]]
    check("目录条目 dir/ 被跳过", "dir/" not in paths, str(paths))
    check("仅含 2 个真实文件", paths == ["dir/a.txt", "root.txt"], str(paths))
    check("两个文件均完成", pkg["complete"] and pkg["counts"]["done"] == 2, str(pkg["counts"]))
    # 用独立计算复核这两个小文件
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for it in pkg["items"]:
            expect = hashlib.sha256(zf.read(it["path"])).hexdigest()
            check(f"目录场景哈希一致 {it['path']}", it["sha256"] == expect)


def scenario_error_paths() -> None:
    print("\n[G] 错误路径")
    http("GET", "/api/batches/no-such-batch", expect_status=404)
    http("POST", "/api/batches", {"packages": []}, expect_status=400)
    http("POST", "/api/batches", {"packages": [{"ref": "sample:../../etc/passwd"}]},
         expect_status=400)
    http("GET", "/api/batches/bx/packages/py/manifest", expect_status=404)


def scenario_handoff_mid_read() -> None:
    print("\n[I] 读取途中转交：待派/在跑随包走、摘要与失败保留、不重复派工")
    # delta（8 文件，无故障）+ beta（4 文件，records.csv 首次读失败），
    # 300ms/文件制造“读取途中”窗口。
    status, batch, _ = http("POST", "/api/batches", {
        "packages": [{"ref": "sample:pkg-delta-many.zip"},
                     {"ref": "sample:pkg-beta.zip"}],
        "slow_ms": 300,
    }, expect_status=201)
    bid = batch["id"]
    delta = find_pkg(batch, "delta-many")

    # 轮询到 delta 至少一个文件 running 再转交
    saw_running = False
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        _, cur, _ = http("GET", f"/api/batches/{bid}")
        dp = find_pkg(cur, "delta-many")
        if any(it["status"] == "running" for it in dp["items"]):
            saw_running = True
            break
        time.sleep(0.05)
    check("转交前 delta 已有文件在读取", saw_running)

    st, resp, _ = http("POST",
                       f"/api/batches/{bid}/packages/{delta['id']}/transfer",
                       expect_status=201)
    nb_id = resp["new_batch_id"]
    handover_url = resp["handover_url"]
    check("转交返回接手链接且指向新批次",
          handover_url == f"/?batch={nb_id}", handover_url)
    check("首次转交非幂等标记", resp.get("idempotent") is False)
    check("转交搬迁了等待中的任务（含待派文件）",
          resp["rehomed_tasks"] >= 1, str(resp.get("rehomed_tasks")))

    # 原批立即不再统计该包
    _, src_after, _ = http("GET", f"/api/batches/{bid}")
    check("原批只剩 beta 一包",
          len(src_after["packages"]) == 1 and "beta" in src_after["packages"][0]["name"],
          str([p["name"] for p in src_after["packages"]]))
    check("原批总数不再含 delta 的 8 个文件",
          src_after["counts"]["total"] == 4, str(src_after["counts"]))

    # 接手批：在跑文件继续算完，最终 8 文件全 done，且无重派（attempts 全 1）
    new_final = wait_batch(nb_id, timeout=30)
    npkg = find_pkg(new_final, "delta-many")
    check("接手批 delta 8 文件全部完成",
          npkg["complete"] and npkg["counts"]["done"] == 8, str(npkg["counts"]))
    check("转交不重复派工：8 文件 attempts 全为 1",
          all(it["attempts"] == 1 for it in npkg["items"]),
          str([it["attempts"] for it in npkg["items"]]))
    check("接手批 source_batch_id 指回原批",
          new_final.get("source_batch_id") == bid, str(new_final.get("source_batch_id")))
    expected = expected_hashes("pkg-delta-many.zip")
    check("接手批 8 个摘要与独立 SHA-256 一致",
          all(it["sha256"] == expected[it["path"]] for it in npkg["items"]))
    # 接手批可下载清单
    st, manifest, _ = http("GET",
                           f"/api/batches/{nb_id}/packages/{npkg['id']}/manifest?format=json",
                           expect_status=200)
    check("接手批清单可下载且 file_count=8",
          isinstance(manifest, dict) and manifest.get("file_count") == 8)

    # 原批的 beta 照常处理：失败保留，补算后完成，且与转交互不干扰
    src_final = wait_batch(bid, timeout=30)
    bpkg = find_pkg(src_final, "beta")
    check("原批 beta 保留 1 个失败状态",
          bpkg["counts"]["failed"] == 1, str(bpkg["counts"]))
    _, r2, _ = http("POST", f"/api/batches/{bid}/packages/{bpkg['id']}/retry",
                    expect_status=200)
    check("原批补算仍可用 requeued=1", r2.get("requeued") == 1)
    src_done = wait_batch(bid, timeout=30)
    check("原批补算后正常完成", src_done["status"] == "completed", src_done["status"])

    # 重复转交同一包：串行再来一次，返回同一个新批次
    st, again, _ = http("POST",
                        f"/api/batches/{bid}/packages/{delta['id']}/transfer",
                        expect_status=200)
    check("重复转交命中幂等（200 + idempotent）",
          again.get("idempotent") is True and again["new_batch_id"] == nb_id,
          str(again.get("new_batch_id")))
    check("幂等转交不搬迁任何任务", again.get("rehomed_tasks") == 0)


def scenario_handoff_failed_and_protection() -> None:
    print("\n[J] 失败项随包转交后接手补算 + 原批留一包保护 + 404")
    # gamma（firmware.bin 首次读失败）+ alpha
    status, batch, _ = http("POST", "/api/batches", {
        "packages": [{"ref": "sample:pkg-gamma.zip"},
                     {"ref": "sample:pkg-alpha.zip"}],
        "slow_ms": 0,
    }, expect_status=201)
    bid = batch["id"]
    final = wait_batch(bid, timeout=30)
    gamma = find_pkg(final, "gamma")
    check("gamma 首跑保留 1 个失败", gamma["counts"]["failed"] == 1,
          str(gamma["counts"]))
    failed_before = next(it for it in gamma["items"] if it["status"] == "failed")
    done_before = {it["id"]: it["sha256"] for it in gamma["items"]
                   if it["status"] == "done"}

    st, resp, _ = http("POST",
                       f"/api/batches/{bid}/packages/{gamma['id']}/transfer",
                       expect_status=201)
    nb_id = resp["new_batch_id"]
    new_final = wait_batch(nb_id, timeout=30)
    ng = find_pkg(new_final, "gamma")
    check("失败状态随包转交（接手批仍 1 failed）",
          ng["counts"]["failed"] == 1, str(ng["counts"]))
    check("已算摘要随包保留（按 item id 不变）",
          all(next(it for it in ng["items"] if it["id"] == iid)["sha256"] == h
              for iid, h in done_before.items()))
    failed_now = next(it for it in ng["items"] if it["status"] == "failed")
    check("失败项身份与错误信息保留",
          failed_now["id"] == failed_before["id"]
          and failed_now.get("error") == failed_before.get("error"))

    # 接手人从新批补算
    st, rr, _ = http("POST",
                     f"/api/batches/{nb_id}/packages/{ng['id']}/retry",
                     expect_status=200)
    check("接手批补算 requeued=1", rr.get("requeued") == 1)
    done_new = wait_batch(nb_id, timeout=30)
    ng2 = find_pkg(done_new, "gamma")
    check("接手批补算后齐备", ng2["complete"], str(ng2["counts"]))
    expected = expected_hashes("pkg-gamma.zip")
    check("接手批全部摘要独立复核一致",
          all(it["sha256"] == expected[it["path"]] for it in ng2["items"]))
    # 接手批下载 SHA256SUMS
    st, text, _ = http("GET",
                       f"/api/batches/{nb_id}/packages/{ng2['id']}/manifest?format=text",
                       expect_status=200)
    check("接手批 SHA256SUMS 含固件正确哈希",
          f"{expected['bin/firmware.bin']}  bin/firmware.bin"
          in (text.decode() if isinstance(text, bytes) else str(text)))

    # 原批只剩 alpha 一包：再转交必须 409，且仍由原批处理
    alpha = find_pkg(wait_batch(bid, timeout=30), "alpha")
    st, err, _ = http("POST",
                      f"/api/batches/{bid}/packages/{alpha['id']}/transfer",
                      expect_status=409)
    check("仅剩一包转交返回 409 且带错误码",
          isinstance(err, dict) and err.get("code") == "BATCH_MUST_KEEP_ONE", str(err))
    still = wait_batch(bid, timeout=30)
    check("被拒后 alpha 仍在原批且正常完成",
          len(still["packages"]) == 1 and still["status"] == "completed",
          str(still["status"]))

    # 不存在的包/批次转交 → 404
    http("POST", f"/api/batches/{bid}/packages/pkg_nonexistent/transfer",
         expect_status=404)
    http("POST", "/api/batches/batch_nonexistent/packages/p/transfer",
         expect_status=404)


def main() -> int:
    print(f"== E2E 核对开始  BASE_URL={BASE_URL} ==")
    wait_health()
    scenario_library()
    scenario_fair_two_packages()
    scenario_single_package_parallel()
    scenario_retry_preserves_hashes()
    scenario_item_retry_gamma()
    scenario_upload_and_retry_all()
    scenario_directory_entries()
    scenario_error_paths()
    scenario_handoff_mid_read()
    scenario_handoff_failed_and_protection()
    print("\n" + "=" * 64)
    for t in TIMINGS:
        print("  计时 | " + t)
    print("=" * 64)
    print(f"E2E 结果：{PASS} 通过，{FAIL} 失败")
    if FAIL:
        print("E2E CHECK FAILED")
        return 1
    print("ALL E2E CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
