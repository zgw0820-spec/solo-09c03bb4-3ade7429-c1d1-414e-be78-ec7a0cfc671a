"""ZIP 交接包 SHA-256 批量清单 —— 核心领域模型与调度器。

调度模型（需求中的“共用两个执行名额”）：

* 全局只有 ``MAX_SLOTS = 2`` 个后台 worker 线程，它们就是两个执行名额；
* 每个包（Package）拥有一个 FIFO 待算队列，所有包的队列注册在同一个
  :class:`FairQueue` 中；
* 派工采用“包级轮询（round-robin）”：每次取任务都从游标处扫描，
  选中一个还有待算文件的包，然后把游标移到该包的下一个包。

由此得到两条被需求明确要求的性质：

1. 只有一个包有待算文件时，两个 worker 会连续从该包取任务，
   于是同一包内最多两个文件同时计算；
2. 两个包都在等待摘要时，派工序列在两个包之间交替
   （A1, B1, A2, B2 ...），任何一个包都不会被另一个包饿死。

文件读取失败（含样例的“首次读取故障注入”）只会把对应 FileItem 置为
``failed``；补算接口只把 failed 项重新入队，done 项及其摘要原样保留。
只有包内全部文件都是 done 时，清单才生成并允许下载。
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
import time
import uuid
import zipfile
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

# ---------------------------------------------------------------------------
# 常量与状态
# ---------------------------------------------------------------------------

MAX_SLOTS = 2
READ_CHUNK_SIZE = 1 << 20  # 1 MiB，分块读取，避免大文件整包入内存
MAX_SLOW_MS = 5000         # 演示用读取延迟上限，防止误用拖垮服务

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_DONE = "done"
STATUS_FAILED = "failed"

STATUS_LABELS = {
    STATUS_PENDING: "待计算",
    STATUS_RUNNING: "计算中",
    STATUS_DONE: "已完成",
    STATUS_FAILED: "读取失败",
}


def new_id(prefix: str = "", length: int = 12) -> str:
    return f"{prefix}{uuid.uuid4().hex[:length]}"


def now_ms() -> int:
    return int(time.time() * 1000)


def iso_utc(ms: Optional[int]) -> Optional[str]:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


# ---------------------------------------------------------------------------
# ZIP 读取与 SHA-256
# ---------------------------------------------------------------------------

class InjectedReadError(OSError):
    """故障注入：指定条目第一次读取时抛出的“读取失败”。"""


def list_zip_entries(zip_path: str | Path) -> list[dict[str, Any]]:
    """列出 ZIP 内全部条目（读取中央目录，不解压、不落盘）。"""
    with zipfile.ZipFile(zip_path) as zf:
        return [
            {
                "name": info.filename,
                "size_bytes": info.file_size,
                "compressed_size": info.compress_size,
                "is_dir": info.is_dir(),
            }
            for info in zf.infolist()
        ]


class FaultyEntryStream:
    """包裹 ZIP 条目解压流；若该文件带首次读取故障，则第一次 ``read`` 抛错。

    故障只触发一次（``item.fault_triggered`` 置位），因此用户对失败文件
    执行“补算”时，新的读取尝试会正常通过 —— 这正是样例要演示的
    “指定文件首次读取失败，补算后成功”。
    """

    def __init__(self, raw: Any, item: "FileItem") -> None:
        self._raw = raw
        self._item = item
        self._fault_raised = False

    def read(self, size: int = -1) -> bytes:
        if (
            not self._fault_raised
            and self._item.inject_first_fault
            and not self._item.fault_triggered
        ):
            self._fault_raised = True
            self._item.fault_triggered = True
            raise InjectedReadError(
                f"故障注入：文件“{self._item.path}”的首次读取被模拟为失败"
                "（样例规则：仅第一次读取失败，补算即可恢复）"
            )
        return self._raw.read(size)

    def close(self) -> None:
        self._raw.close()

    def __enter__(self) -> "FaultyEntryStream":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


def hash_zip_entry(
    zip_path: str | Path,
    entry_name: str,
    item: "FileItem",
    slow_ms: int = 0,
) -> tuple[str, int]:
    """计算 ZIP 内单个条目的 SHA-256（对解压后的字节流分块哈希）。

    返回 ``(hexdigest, 实际读取字节数)``。任何读取异常向上抛出，由 worker
    捕获并把文件标记为 failed。
    """
    if slow_ms and slow_ms > 0:
        # 仅用于观察并行调度的演示延迟（每个文件在开始读取前等待一次）。
        time.sleep(min(int(slow_ms), MAX_SLOW_MS) / 1000.0)

    with zipfile.ZipFile(zip_path) as zf:
        info = zf.getinfo(entry_name)
        with zf.open(info, mode="r") as raw:
            stream: Any = (
                FaultyEntryStream(raw, item)
                if item.inject_first_fault
                else raw
            )
            digest = hashlib.sha256()
            total = 0
            while True:
                chunk = stream.read(READ_CHUNK_SIZE)
                if not chunk:
                    break
                digest.update(chunk)
                total += len(chunk)

    if total != info.file_size:
        raise OSError(
            f"读取字节数 {total} 与 ZIP 目录记录的未压缩大小 {info.file_size} 不一致"
        )
    return digest.hexdigest(), total


def render_sha256sums(manifest: dict[str, Any]) -> str:
    """把清单渲染成标准 ``sha256sum`` 文本格式（``<hash>  <path>``）。"""
    lines = [f"{f['sha256']}  {f['path']}" for f in manifest["files"]]
    return "\n".join(lines) + ("\n" if lines else "")


# ---------------------------------------------------------------------------
# 领域对象
# ---------------------------------------------------------------------------

@dataclass
class FileItem:
    id: str
    path: str
    size_bytes: int
    inject_first_fault: bool = False

    status: str = STATUS_PENDING
    attempts: int = 0
    sha256: Optional[str] = None
    error: Optional[str] = None
    last_error: Optional[str] = None
    fault_triggered: bool = False

    # 调度观测字段
    dispatch_seq: Optional[int] = None
    worker_id: Optional[int] = None
    slots_active_at_dispatch: Optional[int] = None
    dispatched_ms: Optional[int] = None
    started_ms: Optional[int] = None
    finished_ms: Optional[int] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "path": self.path,
            "size_bytes": self.size_bytes,
            "inject_first_fault": self.inject_first_fault,
            "fault_triggered": self.fault_triggered,
            "status": self.status,
            "status_label": STATUS_LABELS[self.status],
            "attempts": self.attempts,
            "sha256": self.sha256,
            "error": self.error,
            "last_error": self.last_error,
            "dispatch_seq": self.dispatch_seq,
            "worker_id": self.worker_id,
            "slots_active_at_dispatch": self.slots_active_at_dispatch,
            "dispatched_ms": self.dispatched_ms,
            "started_ms": self.started_ms,
            "finished_ms": self.finished_ms,
            "started_at": iso_utc(self.started_ms),
            "finished_at": iso_utc(self.finished_ms),
        }


@dataclass
class Task:
    batch_id: str
    package_id: str
    item_id: str
    dispatch_seq: Optional[int] = None
    dispatched_ms: Optional[int] = None
    worker_id: Optional[int] = None
    slots_active: Optional[int] = None


@dataclass
class Package:
    id: str
    batch_id: str
    name: str
    zip_path: str
    ref: str
    zip_size_bytes: int
    fault_targets: list[str]
    items: list[FileItem] = field(default_factory=list)
    manifest: Optional[dict[str, Any]] = None
    created_ms: int = field(default_factory=now_ms)
    lock: threading.RLock = field(default_factory=threading.RLock, compare=False, repr=False)
    # 转交（handoff）跟踪：包被转交后，新批次中同一 Package 对象的
    # transferred_to_batch_id 记录接手批次；原批次侧由 BatchManager 的
    # 包索引/转交记录保证幂等。
    source_batch_id: Optional[str] = None
    transferred_to_batch_id: Optional[str] = None
    transferred_ms: Optional[int] = None

    def item_by_id(self, item_id: str) -> Optional[FileItem]:
        for it in self.items:
            if it.id == item_id:
                return it
        return None

    def counts(self) -> dict[str, int]:
        c = {STATUS_PENDING: 0, STATUS_RUNNING: 0, STATUS_DONE: 0, STATUS_FAILED: 0}
        for it in self.items:
            c[it.status] += 1
        c["total"] = len(self.items)
        return c

    def is_complete(self) -> bool:
        return bool(self.items) and all(it.status == STATUS_DONE for it in self.items)

    def build_manifest(self) -> dict[str, Any]:
        manifest = {
            "manifest_version": "1.0",
            "algorithm": "SHA-256",
            "package_name": self.name,
            "package_ref": self.ref,
            "zip_size_bytes": self.zip_size_bytes,
            "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "file_count": len(self.items),
            "files": [
                {
                    "path": it.path,
                    "size_bytes": it.size_bytes,
                    "sha256": it.sha256,
                }
                for it in self.items
                if it.status == STATUS_DONE
            ],
        }
        self.manifest = manifest
        return manifest

    def to_dict(self) -> dict[str, Any]:
        with self.lock:
            counts = self.counts()
            complete = self.is_complete()
            return {
                "id": self.id,
                "batch_id": self.batch_id,
                "name": self.name,
                "ref": self.ref,
                "zip_size_bytes": self.zip_size_bytes,
                "fault_targets": list(self.fault_targets),
                "created_ms": self.created_ms,
                "counts": counts,
                "complete": complete,
                "manifest_ready": complete,
                "manifest": self.manifest,
                "source_batch_id": self.source_batch_id,
                "transferred_to_batch_id": self.transferred_to_batch_id,
                "transferred_ms": self.transferred_ms,
                "transferred_at": iso_utc(self.transferred_ms),
                "items": [it.to_dict() for it in self.items],
            }


@dataclass
class Batch:
    id: str
    slow_ms: int = 0
    created_ms: int = field(default_factory=now_ms)
    packages: dict[str, Package] = field(default_factory=dict)
    events: list[dict[str, Any]] = field(default_factory=list)
    lock: threading.RLock = field(default_factory=threading.RLock, compare=False, repr=False)
    _event_seq: int = 0
    # 转交产生的接手批次：记录来源批次 id，供页面标注与接手链接展示
    source_batch_id: Optional[str] = None

    def add_event(self, kind: str, **payload: Any) -> dict[str, Any]:
        with self.lock:
            self._event_seq += 1
            event = {
                "seq": self._event_seq,
                "ts_ms": now_ms(),
                "kind": kind,
                **payload,
            }
            self.events.append(event)
            if len(self.events) > 300:
                del self.events[: len(self.events) - 300]
            return event

    def counts(self) -> dict[str, int]:
        total = {STATUS_PENDING: 0, STATUS_RUNNING: 0, STATUS_DONE: 0, STATUS_FAILED: 0, "total": 0}
        for pkg in self.packages.values():
            c = pkg.counts()
            for k in total:
                total[k] += c[k]
        return total

    def status(self) -> str:
        c = self.counts()
        if c[STATUS_RUNNING] > 0:
            return "processing"
        if c[STATUS_FAILED] > 0:
            return "needs_retry"
        if c["total"] > 0 and c[STATUS_DONE] == c["total"]:
            return "completed"
        return "queued"

    def to_dict(self, scheduler_stats: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            events = list(self.events[-120:])
            packages = list(self.packages.values())
        return {
            "id": self.id,
            "created_ms": self.created_ms,
            "created_at": iso_utc(self.created_ms),
            "slow_ms": self.slow_ms,
            "max_slots": MAX_SLOTS,
            "scheduler": scheduler_stats,
            "status": self.status(),
            "counts": self.counts(),
            "source_batch_id": self.source_batch_id,
            "events": events,
            "packages": [p.to_dict() for p in packages],
        }


# ---------------------------------------------------------------------------
# 公平派工队列（包级轮询 + 两个执行名额）
# ---------------------------------------------------------------------------

class FairQueue:
    """跨包公平的任务队列。

    内部为每个包维护一个 deque，并按注册顺序做轮询游标。两个 worker 线程
    调用 :meth:`acquire` 取任务；队列中的 ``_active`` 即当前占用的名额数。
    """

    def __init__(self, max_slots: int = MAX_SLOTS) -> None:
        self.max_slots = max_slots
        self._cv = threading.Condition(threading.Lock())
        self._queues: dict[str, deque[Task]] = {}
        self._order: list[str] = []
        self._rr = 0
        self._active = 0
        self._seq = 0
        self._closed = False

    def register_package(self, key: str) -> None:
        with self._cv:
            if key not in self._queues:
                self._queues[key] = deque()
                self._order.append(key)

    def enqueue(self, key: str, task: Task) -> None:
        with self._cv:
            self._queues[key].append(task)
            self._cv.notify_all()

    def rehome(self, old_key: str, new_key: str, new_batch_id: str) -> int:
        """把 ``old_key`` 包队列里**尚未派工**的任务整体搬到 ``new_key``。

        用于“包转交”：只移动队列中等待中的任务（含待派文件与补算入队的
        失败项），任务对象一一搬迁、不新增也不复制，因此转交本身不会重复
        派工；已经被 worker 取走、正在读取的任务不在任何队列里，不受影响，
        会凭包级索引继续算完（见 ``BatchManager._worker_loop``）。
        每个被搬任务的 ``batch_id`` 改写为新批次，worker 完成后写入新批。

        返回搬迁的任务数。
        """
        with self._cv:
            old = self._queues.get(old_key)
            if old is None:
                return 0
            if new_key not in self._queues:
                self._queues[new_key] = deque()
                self._order.append(new_key)
            moved = 0
            while old:
                task = old.popleft()
                task.batch_id = new_batch_id
                self._queues[new_key].append(task)
                moved += 1
            # 旧包队列已空，从轮询注册表移除，避免空键长期参与扫描；
            # 名额仍由同一个 FairQueue 的两个 worker 提供，新旧批共用。
            del self._queues[old_key]
            if old_key in self._order:
                self._order.remove(old_key)
                if self._order:
                    self._rr %= len(self._order)
                else:
                    self._rr = 0
            self._cv.notify_all()
            return moved

    def acquire(self, worker_id: int) -> Optional[Task]:
        with self._cv:
            while not self._closed:
                task = self._pick_locked(worker_id)
                if task is not None:
                    return task
                self._cv.wait(timeout=0.5)
        return None  # 队列已关闭（仅测试/停机路径）

    def _pick_locked(self, worker_id: int) -> Optional[Task]:
        n = len(self._order)
        if n == 0:
            return None
        for i in range(n):
            idx = (self._rr + i) % n
            key = self._order[idx]
            queue = self._queues.get(key)
            if queue:
                task = queue.popleft()
                # 下次从“选中包的下一个包”开始扫描 => 包级严格轮询
                self._rr = (idx + 1) % n
                self._active += 1
                self._seq += 1
                task.dispatch_seq = self._seq
                task.dispatched_ms = now_ms()
                task.worker_id = worker_id
                task.slots_active = self._active
                return task
        return None

    def release(self) -> None:
        with self._cv:
            self._active = max(0, self._active - 1)
            self._cv.notify_all()

    def stats(self) -> dict[str, Any]:
        with self._cv:
            queued = sum(len(q) for q in self._queues.values())
            return {
                "max_slots": self.max_slots,
                "active_slots": self._active,
                "queued_items": queued,
                "registered_packages": len(self._order),
            }

    def close(self) -> None:
        with self._cv:
            self._closed = True
            self._cv.notify_all()


# ---------------------------------------------------------------------------
# 批次管理器（Flask 单进程内的单例）
# ---------------------------------------------------------------------------

class BatchManager:
    def __init__(
        self,
        data_dir: str | Path,
        samples_dir: str | Path,
        max_slots: int = MAX_SLOTS,
    ) -> None:
        self.data_dir = Path(data_dir)
        self.samples_dir = Path(samples_dir)
        self.uploads_dir = self.data_dir / "uploads"
        self.manifests_dir = self.data_dir / "manifests"
        self.uploads_dir.mkdir(parents=True, exist_ok=True)
        self.manifests_dir.mkdir(parents=True, exist_ok=True)
        self.samples_dir.mkdir(parents=True, exist_ok=True)

        self.max_slots = max_slots
        self.batches: dict[str, Batch] = {}
        self._batches_lock = threading.RLock()
        # 包级索引：包可能在运行中被转交（换批次），而 worker 手里已派工的
        # Task 仍带旧 batch_id。用“包 id → 批次 id”与“包 id → Package”
        # 两个全局索引，让正在读取的文件无论包走到哪都能继续算完。
        self._package_batch_index: dict[str, str] = {}
        self._package_index: dict[str, Package] = {}
        # 转交幂等记录：package_id -> 已生成的接手批次 id。
        # 重复转交同一包直接返回同一个新批次，绝不二次搬迁/重复派工。
        self._transfers: dict[str, str] = {}
        self.queue = FairQueue(max_slots=max_slots)

        self._workers = [
            threading.Thread(
                target=self._worker_loop,
                args=(i,),
                name=f"sha256-slot-{i + 1}",
                daemon=True,
            )
            for i in range(max_slots)
        ]
        for t in self._workers:
            t.start()

    # -- 样例库 / 上传 -----------------------------------------------------

    def _fault_sidecar_path(self, zip_path: Path) -> Path:
        # 约定：pkg-beta.zip 对应 pkg-beta.zip.faults.json
        return Path(str(zip_path) + ".faults.json")

    def read_fault_plan(self, zip_path: Path) -> list[str]:
        sidecar = self._fault_sidecar_path(zip_path)
        if not sidecar.is_file():
            return []
        try:
            data = json.loads(sidecar.read_text(encoding="utf-8"))
            targets = data.get("fail_first_read", [])
            return [str(x) for x in targets]
        except (OSError, json.JSONDecodeError):
            return []

    def list_samples(self) -> list[dict[str, Any]]:
        samples: list[dict[str, Any]] = []
        for zip_path in sorted(self.samples_dir.glob("*.zip"), key=lambda p: p.name):
            entry_count: Optional[int]
            try:
                all_entries = list_zip_entries(zip_path)
                entry_count = sum(1 for e in all_entries if not e["is_dir"])
                valid = True
            except (zipfile.BadZipFile, OSError):
                entry_count = None
                valid = False
            samples.append(
                {
                    "ref": f"sample:{zip_path.name}",
                    "name": zip_path.name,
                    "size_bytes": zip_path.stat().st_size,
                    "entry_count": entry_count,
                    "valid_zip": valid,
                    "faults": self.read_fault_plan(zip_path),
                }
            )
        return samples

    def list_uploads(self) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for path in sorted(self.uploads_dir.glob("*__*.zip"), key=lambda p: p.stat().st_mtime, reverse=True):
            uid, _, original = path.name.partition("__")
            items.append(
                {
                    "ref": f"upload:{uid}",
                    "name": original,
                    "size_bytes": path.stat().st_size,
                }
            )
        return items

    def save_upload(self, filename: str, stream: Any) -> dict[str, Any]:
        safe_name = Path(filename).name.replace("/", "_").replace("\\", "_") or "upload.zip"
        if not safe_name.lower().endswith(".zip"):
            safe_name += ".zip"
        uid = new_id("up_", 10)
        dest = self.uploads_dir / f"{uid}__{safe_name}"
        with open(dest, "wb") as fh:
            while True:
                chunk = stream.read(READ_CHUNK_SIZE)
                if not chunk:
                    break
                fh.write(chunk)
        if not zipfile.is_zipfile(dest):
            dest.unlink(missing_ok=True)
            raise ValueError("上传的文件不是有效的 ZIP 包")
        return {"ref": f"upload:{uid}", "name": safe_name, "size_bytes": dest.stat().st_size}

    def resolve_ref(self, ref: str) -> tuple[Path, str, int]:
        """把 ``sample:<name>`` / ``upload:<uid>`` 解析为磁盘路径。"""
        if ":" not in ref:
            raise ValueError(f"非法的包引用：{ref!r}")
        kind, key = ref.split(":", 1)
        if kind == "sample":
            # 只允许纯文件名，杜绝路径穿越
            if not key or key in (".", "..") or "/" in key or "\\" in key or Path(key).name != key:
                raise ValueError(f"非法的样包名：{key!r}")
            path = (self.samples_dir / key).resolve()
            if not path.is_file() or path.suffix.lower() != ".zip":
                raise FileNotFoundError(f"样包不存在：{key}")
            return path, key, path.stat().st_size
        if kind == "upload":
            matches = list(self.uploads_dir.glob(f"{key}__*.zip"))
            if not matches:
                raise FileNotFoundError(f"上传包不存在或已被清理：{key}")
            path = matches[0]
            original = path.name.partition("__")[2] or path.name
            return path, original, path.stat().st_size
        raise ValueError(f"未知的包来源：{kind!r}")

    # -- 批次生命周期 ------------------------------------------------------

    def create_batch(self, selections: list[dict[str, Any]], slow_ms: int = 0) -> Batch:
        if not selections:
            raise ValueError("至少选择一个 ZIP 包")
        slow_ms = max(0, min(int(slow_ms or 0), MAX_SLOW_MS))
        batch = Batch(id=new_id("batch_", 10), slow_ms=slow_ms)

        # 阶段一：解析并构建全部包/文件项（任何一个 ZIP 非法都在此抛出，
        # 此时批次尚未登记、队列尚未入队，不会留下半截在跑的批次）。
        prepared: list[tuple[Package, str]] = []
        for sel in selections:
            ref = str(sel.get("ref", "")).strip()
            if not ref:
                raise ValueError("选择项缺少 ref")
            zip_path, display_name, zip_size = self.resolve_ref(ref)
            # 只核对文件条目；ZIP 中的目录条目不是“文件”，跳过
            entries = [e for e in list_zip_entries(zip_path) if not e["is_dir"]]
            if not entries:
                raise ValueError(f"ZIP 包内没有任何文件条目：{display_name}")

            requested_faults = sel.get("faults")
            if requested_faults is None:
                faults = set(self.read_fault_plan(zip_path))
            else:
                faults = {str(x) for x in requested_faults}
            entry_names = {e["name"] for e in entries}
            faults &= entry_names  # 只对真实存在的条目注入

            pkg = Package(
                id=new_id("pkg_", 10),
                batch_id=batch.id,
                name=display_name,
                zip_path=str(zip_path),
                ref=ref,
                zip_size_bytes=zip_size,
                fault_targets=sorted(faults),
            )
            for entry in entries:
                pkg.items.append(
                    FileItem(
                        id=new_id("file_", 10),
                        path=entry["name"],
                        size_bytes=entry["size_bytes"],
                        inject_first_fault=entry["name"] in faults,
                    )
                )
            with batch.lock:
                batch.packages[pkg.id] = pkg
            self._package_batch_index[pkg.id] = batch.id
            self._package_index[pkg.id] = pkg
            key = self._queue_key(batch.id, pkg.id)
            prepared.append((pkg, key))
            batch.add_event(
                "package_queued",
                package_id=pkg.id,
                package_name=pkg.name,
                file_count=len(pkg.items),
                fault_targets=pkg.fault_targets,
            )

        # 阶段二：登记批次并注册所有包队列，然后统一入队派工。
        with self._batches_lock:
            self.batches[batch.id] = batch
        for pkg, key in prepared:
            self.queue.register_package(key)
            for item in pkg.items:
                self.queue.enqueue(key, Task(batch_id=batch.id, package_id=pkg.id, item_id=item.id))

        batch.add_event(
            "batch_created",
            batch_id=batch.id,
            package_count=len(selections),
            slow_ms=slow_ms,
            max_slots=self.max_slots,
        )
        return batch

    def get_batch(self, batch_id: str) -> Batch:
        batch = self.batches.get(batch_id)
        if batch is None:
            raise KeyError(batch_id)
        return batch

    def get_package(self, batch_id: str, package_id: str) -> tuple[Batch, Package]:
        batch = self.get_batch(batch_id)
        pkg = batch.packages.get(package_id)
        if pkg is None:
            raise KeyError(package_id)
        return batch, pkg

    # -- 补算 --------------------------------------------------------------

    def retry_failed(self, batch_id: str, package_id: Optional[str] = None,
                      item_id: Optional[str] = None) -> dict[str, int]:
        batch = self.get_batch(batch_id)
        requeued = 0
        targets: list[Package] = []
        if package_id is not None:
            _, pkg = self.get_package(batch_id, package_id)
            targets = [pkg]
        else:
            targets = list(batch.packages.values())

        for pkg in targets:
            with pkg.lock:
                if item_id is not None:
                    items = [pkg.item_by_id(item_id)]
                    items = [it for it in items if it is not None]
                else:
                    items = list(pkg.items)
                for item in items:
                    if item.status != STATUS_FAILED:
                        continue
                    item.status = STATUS_PENDING
                    item.error = None
                    item.dispatch_seq = None
                    item.worker_id = None
                    item.slots_active_at_dispatch = None
                    item.dispatched_ms = None
                    item.started_ms = None
                    item.finished_ms = None
                    # 注意：sha256 本来就是 None（失败项没有摘要）；
                    # 已完成的文件根本不会进入这个循环，摘要完整保留。
                    key = self._queue_key(batch.id, pkg.id)
                    self.queue.register_package(key)
                    self.queue.enqueue(
                        key,
                        Task(batch_id=batch.id, package_id=pkg.id, item_id=item.id),
                    )
                    requeued += 1

        if requeued:
            batch.add_event(
                "retry_failed",
                package_id=package_id,
                item_id=item_id,
                requeued=requeued,
            )
        return {"requeued": requeued}

    # -- 转交 --------------------------------------------------------------

    def transfer_package(self, batch_id: str, package_id: str) -> dict[str, Any]:
        """把一个包从原批次单独转交（handoff）到一个新的接手批次。

        关键语义（与需求逐条对应）：

        * **原批至少留一包**：原批次只剩这一包时拒绝（PermissionError → 409）；
        * **不重复派工**：待派文件（含已受理补算重新入队的失败项）通过
          ``FairQueue.rehome`` 整体搬迁，任务一一移动、不新增不复制；
        * **正在读的继续算**：已被 worker 取走的任务不在队列里，靠包级索引
          解析当前归属，读完后直接落到接手批次；
        * **保留摘要与失败状态**：Package 与全部 FileItem 对象原样迁移，
          done 项的 sha256、failed 项的错误/尝试次数均不触碰；
        * **幂等**：同一包重复转交返回**同一个**新批次；
        * **失败仍归原批**：任何前置校验不通过都在改动前抛出，状态不变；
        * **共用两个名额**：新旧批仍挂在同一个 FairQueue、同一对 worker 上。
        """
        with self._batches_lock:
            # 幂等快路径：该包此前已转交，直接返回同一个接手批次。
            existing = self._transfers.get(package_id)
            if existing is not None:
                new_batch = self.get_batch(existing)
                return {
                    "idempotent": True,
                    "package_id": package_id,
                    "source_batch_id": batch_id,
                    "new_batch_id": new_batch.id,
                    "new_batch": new_batch.to_dict(self.queue.stats()),
                    "rehomed_tasks": 0,
                    "handover_url": f"/?batch={new_batch.id}",
                }

            source_batch = self.get_batch(batch_id)
            with source_batch.lock:
                pkg = source_batch.packages.get(package_id)
                if pkg is None:
                    raise KeyError(package_id)
                # 原批必须至少保留一个包，禁止把整批转交空。
                if len(source_batch.packages) <= 1:
                    raise PermissionError(
                        "原批次至少要保留一个 ZIP 包：该批次仅剩这一个包，不能转交"
                    )

                # 接手批次：独立新批次，沿用原批演示延迟与全部包状态。
                new_batch = Batch(
                    id=new_id("batch_", 10),
                    slow_ms=source_batch.slow_ms,
                    source_batch_id=source_batch.id,
                )
                old_key = self._queue_key(source_batch.id, pkg.id)
                new_key = self._queue_key(new_batch.id, pkg.id)

                # 1) 搬迁尚未派工的队列任务（待派 + 已受理补算），不重复派工。
                self.queue.register_package(new_key)
                rehomed = self.queue.rehome(old_key, new_key, new_batch.id)

                # 2) 包对象整体迁移：文件项、已得摘要、失败状态与尝试记录原样保留。
                del source_batch.packages[pkg.id]
                pkg.batch_id = new_batch.id
                pkg.source_batch_id = source_batch.id
                pkg.transferred_to_batch_id = new_batch.id
                pkg.transferred_ms = now_ms()
                with new_batch.lock:
                    new_batch.packages[pkg.id] = pkg
                self.batches[new_batch.id] = new_batch

                # 3) 更新包级索引：worker（含正在读取该包文件的线程）之后
                #    都按新归属定位批次，正在读的文件继续算完并计入新批。
                self._package_batch_index[pkg.id] = new_batch.id
                self._transfers[pkg.id] = new_batch.id

                # 4) 双侧事件，便于审计与页面日志展示。
                source_batch.add_event(
                    "package_transferred_out",
                    package_id=pkg.id,
                    package_name=pkg.name,
                    new_batch_id=new_batch.id,
                    rehomed_tasks=rehomed,
                )
                new_batch.add_event(
                    "package_transferred_in",
                    package_id=pkg.id,
                    package_name=pkg.name,
                    source_batch_id=source_batch.id,
                    rehomed_tasks=rehomed,
                )
                new_batch.add_event(
                    "batch_created",
                    batch_id=new_batch.id,
                    package_count=1,
                    slow_ms=new_batch.slow_ms,
                    max_slots=self.max_slots,
                    via="handoff",
                    source_batch_id=source_batch.id,
                )

        # 转交后原批不再统计这份包：counts() 只遍历当前批次内的 packages，
        # 包已从 source_batch.packages 移除，天然不再计入。
        return {
            "idempotent": False,
            "package_id": package_id,
            "package_name": pkg.name,
            "source_batch_id": source_batch.id,
            "new_batch_id": new_batch.id,
            "new_batch": new_batch.to_dict(self.queue.stats()),
            "source_batch": source_batch.to_dict(self.queue.stats()),
            "rehomed_tasks": rehomed,
            "handover_url": f"/?batch={new_batch.id}",
        }

    # -- 清单 --------------------------------------------------------------

    def manifest_bytes(self, batch_id: str, package_id: str, fmt: str = "json") -> tuple[bytes, str, str]:
        _, pkg = self.get_package(batch_id, package_id)
        with pkg.lock:
            if not pkg.is_complete():
                c = pkg.counts()
                raise PermissionError(
                    f"清单尚未齐备：{pkg.name} 仍有 {c[STATUS_PENDING] + c[STATUS_RUNNING]} 个文件未算完、"
                    f"{c[STATUS_FAILED]} 个文件读取失败"
                )
            manifest = pkg.manifest or pkg.build_manifest()
            manifest_copy = json.loads(json.dumps(manifest))  # 快照，避免序列化期间被改

        stem = Path(pkg.name).stem
        if fmt == "text":
            body = render_sha256sums(manifest_copy).encode("utf-8")
            return body, "text/plain; charset=utf-8", f"{stem}.SHA256SUMS"
        body = (json.dumps(manifest_copy, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        return body, "application/json; charset=utf-8", f"{stem}.manifest.json"

    def _write_manifest_file(self, batch: Batch, pkg: Package) -> None:
        try:
            out_dir = self.manifests_dir / batch.id
            out_dir.mkdir(parents=True, exist_ok=True)
            manifest = pkg.manifest or pkg.build_manifest()
            target = out_dir / f"{pkg.id}.manifest.json"
            tmp = target.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, target)
        except OSError:
            # 清单文件落盘失败不影响页面下载（下载时会即时序列化）
            pass

    # -- worker ------------------------------------------------------------

    @staticmethod
    def _queue_key(batch_id: str, package_id: str) -> str:
        return f"{batch_id}::{package_id}"

    def _worker_loop(self, worker_id: int) -> None:
        while True:
            task = self.queue.acquire(worker_id)
            if task is None:
                break  # 队列关闭（进程退出/测试）
            try:
                # 包可能在任务派工后被转交：以包级索引解析当前归属，
                # 正在读取的文件不中断、不重派，完成后写入（可能已变更的）
                # 接手批次；队列里等待的任务则已在转交时随包搬到新队列，
                # 其 Task.batch_id 也已改写。
                pkg = self._package_index.get(task.package_id)
                if pkg is None:
                    continue
                current_batch_id = self._package_batch_index.get(task.package_id, task.batch_id)
                batch = self.batches.get(current_batch_id)
                if batch is None:
                    continue
                item = pkg.item_by_id(task.item_id)
                if item is None:
                    continue

                with pkg.lock:
                    item.status = STATUS_RUNNING
                    item.attempts += 1
                    item.started_ms = now_ms()
                    item.error = None
                    # 把队列在派工瞬间记录的调度观测信息回写到文件项
                    item.dispatch_seq = task.dispatch_seq
                    item.worker_id = task.worker_id
                    item.slots_active_at_dispatch = task.slots_active
                    item.dispatched_ms = task.dispatched_ms

                try:
                    digest, _size = hash_zip_entry(pkg.zip_path, item.path, item, batch.slow_ms)
                    with pkg.lock:
                        item.sha256 = digest
                        item.size_bytes = _size
                        item.status = STATUS_DONE
                        item.finished_ms = now_ms()
                        item.error = None
                    batch.add_event(
                        "file_done",
                        package_id=pkg.id,
                        package_name=pkg.name,
                        item_id=item.id,
                        path=item.path,
                        attempt=item.attempts,
                        worker=worker_id + 1,
                        sha256=digest,
                    )
                    self._after_item_settled(batch, pkg)
                except Exception as exc:  # 读取失败（含注入）→ 标记 failed，等待补算
                    message = f"{type(exc).__name__}: {exc}"
                    with pkg.lock:
                        item.status = STATUS_FAILED
                        item.finished_ms = now_ms()
                        item.error = message
                        item.last_error = message
                    batch.add_event(
                        "file_failed",
                        package_id=pkg.id,
                        package_name=pkg.name,
                        item_id=item.id,
                        path=item.path,
                        attempt=item.attempts,
                        worker=worker_id + 1,
                        error=message,
                        injected=item.inject_first_fault and item.fault_triggered,
                    )
            finally:
                self.queue.release()

    def _after_item_settled(self, batch: Batch, pkg: Package) -> None:
        with pkg.lock:
            complete = pkg.is_complete()
            if complete and pkg.manifest is None:
                pkg.build_manifest()
                manifest_ready = True
            else:
                manifest_ready = pkg.manifest is not None
        if complete and manifest_ready:
            self._write_manifest_file(batch, pkg)
            batch.add_event(
                "manifest_ready",
                package_id=pkg.id,
                package_name=pkg.name,
                file_count=len(pkg.items),
            )

    # -- 快照 --------------------------------------------------------------

    def batch_snapshot(self, batch_id: str) -> dict[str, Any]:
        batch = self.get_batch(batch_id)
        return batch.to_dict(self.queue.stats())

    def overview(self) -> dict[str, Any]:
        with self._batches_lock:
            batches = list(self.batches.values())
        latest = batches[-1].id if batches else None
        return {
            "max_slots": self.max_slots,
            "scheduler": self.queue.stats(),
            "batch_count": len(batches),
            "latest_batch_id": latest,
            "samples_dir": str(self.samples_dir),
            "data_dir": str(self.data_dir),
        }
