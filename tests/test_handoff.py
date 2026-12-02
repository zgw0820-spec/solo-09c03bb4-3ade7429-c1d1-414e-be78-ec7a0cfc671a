#!/usr/bin/env python3
"""包转交（handoff）语义的集成测试（纯标准库，直接驱动 BatchManager）。

运行： .venv/bin/python tests/test_handoff.py
覆盖需求：
  1. FairQueue.rehome 只搬等待中任务、不复制不重复派工，旧队列注销；
  2. 转交后包进入全新接手批次，原批不再统计该包且至少留一包；
  3. 已完成摘要与失败状态原样保留（同 item id、同 sha256、同 attempts）；
  4. 读取途中转交：正在读的文件继续算完并落到接手批次，不中断不重派；
  5. 待派文件与已受理的补算（failed 重入队）随包转交，由接手批补算；
  6. 重复转交同一包返回同一个新批次（幂等），并发双击也只生成一个新批；
  7. 原批仅剩一包时转交被拒（PermissionError），状态不变，仍由原批处理；
  8. 新旧批共用同一个 FairQueue 的两个执行名额（worker 数不变、峰值 ≤ 2）。
"""

from __future__ import annotations

import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from app.core import (  # noqa: E402
    BatchManager,
    FairQueue,
    STATUS_DONE,
    STATUS_FAILED,
    STATUS_PENDING,
    STATUS_RUNNING,
    Task,
)

FAILURES: list[str] = []
PASSED = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASSED
    if cond:
        PASSED += 1
        print(f"  PASS  {name}")
    else:
        FAILURES.append(f"{name} {detail}")
        print(f"  FAIL  {name}  {detail}")


def wait_until(predicate, timeout: float = 10.0, interval: float = 0.01) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def make_manager(tmp: Path) -> BatchManager:
    samples = tmp / "samples"
    samples.mkdir()
    # 用仓库自带确定性样包（测试只读使用，复制到临时独立目录）
    for name in [
        "pkg-alpha.zip",
        "pkg-beta.zip",
        "pkg-gamma.zip",
        "pkg-delta-many.zip",
        "pkg-beta.zip.faults.json",
        "pkg-gamma.zip.faults.json",
    ]:
        src = REPO_ROOT / "samples" / name
        if src.exists():
            shutil.copy2(src, samples / name)
    return BatchManager(data_dir=tmp / "data", samples_dir=samples, max_slots=2)


def settle(manager: BatchManager, batch_id: str, timeout: float = 20.0) -> dict:
    """等到批次没有 pending/running（终态 completed 或 needs_retry）。"""
    def done() -> bool:
        snap = manager.batch_snapshot(batch_id)
        return snap["status"] in ("completed", "needs_retry")
    assert wait_until(done, timeout=timeout), f"批次 {batch_id} 未到终态"
    return manager.batch_snapshot(batch_id)


# --------------------------------------------------------------------- cases

def test_rehome_moves_only_waiting_tasks() -> None:
    print("\n[1] FairQueue.rehome：只搬等待中任务、不复制，旧队列注销")
    q = FairQueue(max_slots=2)
    q.register_package("b1::p1")
    q.register_package("b2::p2")
    for i in range(3):
        q.enqueue("b1::p1", Task("b1", "p1", f"x{i}"))
    moved = q.rehome("b1::p1", "b2::p2", "b2")
    check("搬迁任务数=3", moved == 3, f"moved={moved}")
    check("旧键已注销", "b1::p1" not in q._queues and "b1::p1" not in q._order)
    check("任务全部落在新队列且 batch_id 已改写",
          len(q._queues["b2::p2"]) == 3 and all(t.batch_id == "b2" for t in q._queues["b2::p2"]))
    check("队列任务总量不变（无重复派工）", q.stats()["queued_items"] == 3)
    # 不存在的旧键返回 0，不报错
    check("未知旧键 rehome 返回 0", q.rehome("nope::x", "b2::p2", "b2") == 0)


def test_transfer_basic_and_stats() -> None:
    print("\n[2] 转交基本语义：新批次、原批移除、摘要/失败保留")
    with tempfile.TemporaryDirectory() as td:
        mgr = make_manager(Path(td))
        batch = mgr.create_batch(
            [{"ref": "sample:pkg-alpha.zip"}, {"ref": "sample:pkg-beta.zip"}],
            slow_ms=0,
        )
        bid = batch.id
        final = settle(mgr, bid)  # beta 首跑有 1 个 failed
        check("原批终态 needs_retry（beta 1 失败）", final["status"] == "needs_retry",
              str(final["status"]))
        pkgs = {p["name"]: p for p in final["packages"]}
        beta = pkgs["pkg-beta.zip"]
        alpha = pkgs["pkg-alpha.zip"]
        # 快照转交前的状态
        beta_before = {it["id"]: (it["status"], it["sha256"], it["attempts"]) for it in beta["items"]}
        alpha_done_before = sum(1 for it in alpha["items"] if it["status"] == STATUS_DONE)

        result = mgr.transfer_package(bid, beta["id"])
        check("返回新批次 id 且与原批不同", result["new_batch_id"] != bid)
        check("新批 source_batch_id 指回原批",
              result["new_batch"]["source_batch_id"] == bid)
        nb_id = result["new_batch_id"]

        src = mgr.batch_snapshot(bid)
        new = mgr.batch_snapshot(nb_id)
        check("原批只剩 alpha 一包", len(src["packages"]) == 1 and
              src["packages"][0]["name"] == "pkg-alpha.zip")
        check("原批统计不再含 beta 的文件",
              src["counts"]["total"] == alpha["counts"]["total"])
        check("接手批只含 beta 一包", len(new["packages"]) == 1 and
              new["packages"][0]["name"] == "pkg-beta.zip")
        check("接手批保留失败状态（1 failed）", new["counts"][STATUS_FAILED] == 1,
              str(new["counts"]))
        beta_after = {it["id"]: (it["status"], it["sha256"], it["attempts"])
                      for it in new["packages"][0]["items"]}
        check("文件项状态/摘要/尝试次数逐项不变", beta_after == beta_before,
              f"before={beta_before} after={beta_after}")
        check("原批 alpha 的完成数不受影响",
              mgr.batch_snapshot(bid)["counts"][STATUS_DONE] == alpha_done_before)
        # 包上的转交标记
        pkg_obj = mgr._package_index[beta["id"]]
        check("Package 转交标记完整",
              pkg_obj.batch_id == nb_id and pkg_obj.source_batch_id == bid
              and pkg_obj.transferred_to_batch_id == nb_id
              and pkg_obj.transferred_ms is not None)
        # 事件
        kinds_out = [e["kind"] for e in src["events"]]
        kinds_in = [e["kind"] for e in new["events"]]
        check("原批记录 package_transferred_out", "package_transferred_out" in kinds_out)
        check("接手批记录 package_transferred_in + handoff 建批",
              "package_transferred_in" in kinds_in and
              any(e.get("via") == "handoff" for e in new["events"] if e["kind"] == "batch_created"))
        mgr.queue.close()


def test_last_package_protection() -> None:
    print("\n[3] 原批仅剩一包：转交拒绝且状态不变（仍由原批处理）")
    with tempfile.TemporaryDirectory() as td:
        mgr = make_manager(Path(td))
        batch = mgr.create_batch([{"ref": "sample:pkg-alpha.zip"}], slow_ms=0)
        bid = batch.id
        pkg_id = batch.packages and next(iter(batch.packages))
        try:
            mgr.transfer_package(bid, pkg_id)
            raised = False
        except PermissionError:
            raised = True
        check("仅剩一包时抛 PermissionError", raised)
        snap = mgr.batch_snapshot(bid)
        check("拒绝后原批仍是同一包、统计不变",
              len(snap["packages"]) == 1 and snap["packages"][0]["id"] == pkg_id)
        check("没有产生任何转交记录", pkg_id not in mgr._transfers)
        check("批次总数仍为 1", len(mgr.batches) == 1)
        settle(mgr, bid)
        mgr.queue.close()


def test_transfer_while_reading_continues() -> None:
    print("\n[4] 读取途中转交：在跑文件继续算完并计入接手批，不重派")
    with tempfile.TemporaryDirectory() as td:
        mgr = make_manager(Path(td))
        # delta 8 文件 + 300ms/文件，保证转交瞬间有文件正在 running
        batch = mgr.create_batch(
            [{"ref": "sample:pkg-delta-many.zip"}, {"ref": "sample:pkg-alpha.zip"}],
            slow_ms=300,
        )
        bid = batch.id
        delta_id = next(pid for pid, p in batch.packages.items() if "delta" in p.name)

        # 等到 delta 至少有一个文件进入 running 再转交
        def any_running() -> bool:
            pkg = mgr._package_index[delta_id]
            return any(it.status == STATUS_RUNNING for it in pkg.items)
        check("转交前观察到 running 文件", wait_until(any_running, timeout=5))

        pkg_obj = mgr._package_index[delta_id]
        running_ids_at_transfer = {it.id for it in pkg_obj.items if it.status == STATUS_RUNNING}
        attempts_at_transfer = {it.id: it.attempts for it in pkg_obj.items}
        result = mgr.transfer_package(bid, delta_id)
        nb_id = result["new_batch_id"]
        check("转交瞬间确有文件在读取", len(running_ids_at_transfer) >= 1,
              str(running_ids_at_transfer))

        final_new = settle(mgr, nb_id, timeout=20)
        pkg_new = final_new["packages"][0]
        check("接手批 delta 8 文件全部 done", pkg_new["counts"][STATUS_DONE] == 8
              and pkg_new["complete"], str(pkg_new["counts"]))
        # 在跑的文件没有被重派：attempts 仅自然 +1（running 的当时已计 1 次）
        no_duplicate = all(
            next(it for it in pkg_new["items"] if it["id"] == iid)["attempts"]
            == attempts_at_transfer[iid] + (1 if iid in running_ids_at_transfer else 1)
            for iid in attempts_at_transfer
        )
        # 更直接的断言：每个文件 attempts 恰好为 1（首跑即成功，无任何重派）
        check("无重复派工：8 个文件 attempts 全为 1",
              all(it["attempts"] == 1 for it in pkg_new["items"]),
              str([it["attempts"] for it in pkg_new["items"]]))
        check("在跑文件完成后归入接手批",
              all(next(it for it in pkg_new["items"] if it["id"] == iid)["status"]
                  == STATUS_DONE for iid in running_ids_at_transfer))
        # 原批只剩 alpha 且能独立跑完
        settle(mgr, bid, timeout=20)
        src = mgr.batch_snapshot(bid)
        check("原批仅剩 alpha 并正常完成",
              len(src["packages"]) == 1 and src["status"] == "completed",
              str(src["status"]))
        # 名额始终只有两个 worker
        check("仍是两个 worker（名额共享）", len(mgr._workers) == 2
              and mgr.queue.stats()["max_slots"] == 2)
        mgr.queue.close()


def test_pending_and_retry_follow_package() -> None:
    print("\n[5] 待派文件与已受理补算随包转交，接手批可补算并下载清单")
    with tempfile.TemporaryDirectory() as td:
        mgr = make_manager(Path(td))
        # gamma 3 文件，其中 firmware.bin 首次读失败
        batch = mgr.create_batch(
            [{"ref": "sample:pkg-gamma.zip"}, {"ref": "sample:pkg-alpha.zip"}],
            slow_ms=0,
        )
        bid = batch.id
        settle(mgr, bid)
        gamma_id = next(pid for pid, p in batch.packages.items() if "gamma" in p.name)

        # 先在原批受理一次补算（立即重新入队），再立刻转交：补算任务应随包走
        rr = mgr.retry_failed(bid, package_id=gamma_id)
        check("原批受理补算并重新入队 1 项", rr["requeued"] == 1, str(rr))
        old_key = mgr._queue_key(bid, gamma_id)
        queued_before = len(mgr.queue._queues.get(old_key, []))
        result = mgr.transfer_package(bid, gamma_id)
        nb_id = result["new_batch_id"]
        check("转交搬迁了队列中的补算/待派任务", result["rehomed_tasks"] == queued_before
              and result["rehomed_tasks"] >= 1,
              f"rehomed={result['rehomed_tasks']} queued_before={queued_before}")
        check("旧队列已注销，补算不在原批", old_key not in mgr.queue._queues)

        final_new = settle(mgr, nb_id, timeout=20)
        pkg_new = final_new["packages"][0]
        check("接手批补算后整包齐备", pkg_new["complete"], str(pkg_new["counts"]))
        check("原失败项 attempts=2 且拿到摘要",
              any(it["path"] == "bin/firmware.bin" and it["attempts"] == 2 and it["sha256"]
                  for it in pkg_new["items"]))
        # 接手批可以下载清单
        body, mime, name = mgr.manifest_bytes(nb_id, pkg_new["id"], fmt="json")
        check("接手批可下载 JSON 清单", mime.startswith("application/json") and len(body) > 10)
        body_txt, _mime, _name = mgr.manifest_bytes(nb_id, pkg_new["id"], fmt="text")
        check("接手批可下载 SHA256SUMS", b"bin/firmware.bin" in body_txt)
        mgr.queue.close()


def test_idempotent_and_concurrent_transfer() -> None:
    print("\n[6] 重复转交幂等：串行与并发双击都只生成一个接手批")
    with tempfile.TemporaryDirectory() as td:
        mgr = make_manager(Path(td))
        batch = mgr.create_batch(
            [{"ref": "sample:pkg-alpha.zip"}, {"ref": "sample:pkg-beta.zip"}],
            slow_ms=0,
        )
        bid = batch.id
        settle(mgr, bid)
        beta_id = next(pid for pid, p in batch.packages.items() if "beta" in p.name)

        first = mgr.transfer_package(bid, beta_id)
        second = mgr.transfer_package(bid, beta_id)
        check("串行重复转交返回同一新批次",
              first["new_batch_id"] == second["new_batch_id"] and second["idempotent"] is True)
        check("幂等调用 rehomed_tasks=0（不二次搬迁）", second["rehomed_tasks"] == 0)

        # 并发双击：两个线程同时对**源批次中的同一个包**发起首次转交，
        # 必须只有一个真正建批，另一个命中同一条幂等记录。
        # 先再建一个含 3 个包的批次，取其中一个作为并发转交目标。
        batch2 = mgr.create_batch(
            [{"ref": "sample:pkg-alpha.zip"},
             {"ref": "sample:pkg-beta.zip"},
             {"ref": "sample:pkg-gamma.zip"}],
            slow_ms=0,
        )
        bid2 = batch2.id
        target_id = next(pid for pid, p in batch2.packages.items() if "alpha" in p.name)
        settle(mgr, bid2)
        results: list[dict] = []
        errors: list[Exception] = []
        barrier = threading.Barrier(2)

        def call() -> None:
            try:
                barrier.wait()
                results.append(mgr.transfer_package(bid2, target_id))
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        t1 = threading.Thread(target=call)
        t2 = threading.Thread(target=call)
        t1.start(); t2.start(); t1.join(); t2.join()
        check("并发转交无异常", not errors, str(errors))
        new_ids = {r["new_batch_id"] for r in results}
        check("并发双击只生成一个接手批次且两次返回相同",
              len(results) == 2 and len(new_ids) == 1, str([r["new_batch_id"] for r in results]))
        check("其中一次走幂等路径（idempotent=True）",
              sorted(r["idempotent"] for r in results) == [False, True])
        check("源批次只少了这一个包（仍留 2 包）",
              len(mgr.batch_snapshot(bid2)["packages"]) == 2)
        check("系统中批次总数未因双击膨胀（2 个源批 + 2 个接手批 = 4）",
              len(mgr.batches) == 4, f"batches={list(mgr.batches)}")
        mgr.queue.close()


def test_shared_slots_across_batches() -> None:
    print("\n[7] 新旧批共用两个名额：全局 active 峰值 ≤ 2")
    with tempfile.TemporaryDirectory() as td:
        mgr = make_manager(Path(td))
        batch = mgr.create_batch(
            [{"ref": "sample:pkg-delta-many.zip"}, {"ref": "sample:pkg-alpha.zip"}],
            slow_ms=200,
        )
        bid = batch.id
        delta_id = next(pid for pid, p in batch.packages.items() if "delta" in p.name)
        check("等到有文件在跑后转交", wait_until(
            lambda: any(it.status == STATUS_RUNNING for it in mgr._package_index[delta_id].items),
            timeout=5))
        mgr.transfer_package(bid, delta_id)
        # 让两批都跑一会儿，反复采样全局 active_slots
        peak = 0
        end = time.monotonic() + 2.0
        while time.monotonic() < end:
            peak = max(peak, mgr.queue.stats()["active_slots"])
            time.sleep(0.01)
        check("转交后全局名额峰值 ≤ 2", peak <= 2, f"peak={peak}")
        check("观察到两个名额都被占用（两批共享）", peak == 2, f"peak={peak}")
        mgr.queue.close()


def main() -> int:
    print("== 包转交（handoff）集成测试 ==")
    test_rehome_moves_only_waiting_tasks()
    test_transfer_basic_and_stats()
    test_last_package_protection()
    test_transfer_while_reading_continues()
    test_pending_and_retry_follow_package()
    test_idempotent_and_concurrent_transfer()
    test_shared_slots_across_batches()
    print(f"\n结果：{PASSED} 通过，{len(FAILURES)} 失败")
    if FAILURES:
        for f in FAILURES:
            print(" -", f)
        return 1
    print("ALL HANDOFF TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
