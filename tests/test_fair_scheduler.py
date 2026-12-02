#!/usr/bin/env python3
"""FairQueue 调度核心的独立单元测试（纯标准库，无需启动 Flask）。

运行： .venv/bin/python tests/test_fair_scheduler.py
验证：
  1. 两个包都有待算任务时，派工顺序按包严格轮询 A1,B1,A2,B2,...；
  2. 只有一个包时，两个 worker（两个名额）会同时处理该包的两个任务；
  3. 在运行过程中追加任务（模拟补算重新入队）能被继续派工；
  4. 任意时刻占用名额不超过 2。
"""

from __future__ import annotations

import sys
import threading
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from app.core import FairQueue, Task  # noqa: E402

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


def wait_until(predicate, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def start_workers(q: FairQueue, n_workers: int, work_seconds: float,
                  records: list[tuple[int, str, float, float]],
                  active: dict, max_seen: dict) -> list[threading.Thread]:
    """启动 n_workers 个模拟 worker；每个任务睡 work_seconds 并记录区间。

    线程在 ``q.close()`` 后从 acquire 拿到 None 自行退出。
    """
    lock = threading.Lock()

    def worker(wid: int) -> None:
        while True:
            task = q.acquire(wid)
            if task is None:
                return
            label = task.item_id
            start = time.monotonic()
            with lock:
                active["n"] += 1
                max_seen["n"] = max(max_seen["n"], active["n"])
            time.sleep(work_seconds)
            end = time.monotonic()
            with lock:
                active["n"] -= 1
                records.append((task.dispatch_seq or 0, label, start, end))

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(n_workers)]
    for t in threads:
        t.start()
    return threads


def shutdown(q: FairQueue, threads: list[threading.Thread]) -> None:
    q.close()
    for t in threads:
        t.join(timeout=5)


def test_round_robin_two_packages() -> None:
    print("\n[1] 两包并存：包级轮询派工顺序")
    q = FairQueue(max_slots=2)
    q.register_package("batch::A")
    q.register_package("batch::B")
    for i in range(1, 5):
        q.enqueue("batch::A", Task("b", "A", f"A{i}"))
        q.enqueue("batch::B", Task("b", "B", f"B{i}"))

    records: list[tuple[int, str, float, float]] = []
    active = {"n": 0}
    max_seen = {"n": 0}
    threads = start_workers(q, 2, 0.02, records, active, max_seen)
    assert wait_until(lambda: len(records) == 8)
    shutdown(q, threads)

    order = [label for _seq, label, _s, _e in sorted(records, key=lambda r: r[0])]
    expected = ["A1", "B1", "A2", "B2", "A3", "B3", "A4", "B4"]
    check("派工序列严格 A/B 交替", order == expected, f"actual={order}")
    check("并发峰值不超过 2 个名额", max_seen["n"] <= 2, f"max={max_seen['n']}")
    check("确实观察到 2 个任务同时在跑", max_seen["n"] == 2, f"max={max_seen['n']}")


def test_single_package_two_slots() -> None:
    print("\n[2] 只有一包待算：两个名额同时算两个文件")
    q = FairQueue(max_slots=2)
    q.register_package("batch::S")
    for i in range(1, 5):
        q.enqueue("batch::S", Task("b", "S", f"S{i}"))

    records: list[tuple[int, str, float, float]] = []
    active = {"n": 0}
    max_seen = {"n": 0}
    t0 = time.monotonic()
    threads = start_workers(q, 2, 0.12, records, active, max_seen)
    assert wait_until(lambda: len(records) == 4)
    last_end = max(r[3] for r in records)
    wall = last_end - t0
    shutdown(q, threads)

    check("4 个任务全部执行", len(records) == 4, f"n={len(records)}")
    check("峰值并发为 2", max_seen["n"] == 2, f"max={max_seen['n']}")
    # 串行需要 4*0.12=0.48s；两名额两波约 0.24s，留宽限断言 < 0.40s
    check("总耗时接近两波而非四波（<0.40s）", wall < 0.40, f"wall={wall:.3f}s")
    intervals = sorted((s, e) for _seq, _l, s, e in records)
    overlap = any(
        intervals[i][0] < intervals[i + 1][1] and intervals[i + 1][0] < intervals[i][1]
        for i in range(len(intervals) - 1)
    )
    check("存在时间区间重叠的两个任务", overlap)


def test_late_enqueue_like_retry() -> None:
    print("\n[3] 运行中追加任务（模拟补算重新入队）")
    q = FairQueue(max_slots=2)
    q.register_package("batch::R")
    q.enqueue("batch::R", Task("b", "R", "R1"))

    records: list[tuple[int, str, float, float]] = []
    active = {"n": 0}
    max_seen = {"n": 0}
    threads = start_workers(q, 2, 0.05, records, active, max_seen)
    assert wait_until(lambda: any(r[1] == "R1" for r in records))
    # 等 worker 回到等待状态后再补算入队
    time.sleep(0.12)
    q.enqueue("batch::R", Task("b", "R", "R1-retry"))
    assert wait_until(lambda: any(r[1] == "R1-retry" for r in records), timeout=5)
    shutdown(q, threads)

    labels = [r[1] for r in records]
    check("首任务执行", "R1" in labels, f"labels={labels}")
    check("追加的补算任务被继续派工", "R1-retry" in labels, f"labels={labels}")
    check("名额峰值始终 ≤ 2", max_seen["n"] <= 2, f"max={max_seen['n']}")


def main() -> int:
    print("== FairQueue 调度核心测试 ==")
    test_round_robin_two_packages()
    test_single_package_two_slots()
    test_late_enqueue_like_retry()
    print(f"\n结果：{PASSED} 通过，{len(FAILURES)} 失败")
    if FAILURES:
        for f in FAILURES:
            print(" -", f)
        return 1
    print("ALL SCHEDULER TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
