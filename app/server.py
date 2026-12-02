"""Flask 批处理页：ZIP 样包 SHA-256 清单批量生成。

启动方式：
    本地：  .venv/bin/python -m app.server            （默认 0.0.0.0:8000，PORT 可改）
    容器：  gunicorn -w 1 --threads 8 -b 0.0.0.0:8000 app.server:app

注意：批次状态保存在进程内存中，因此 Dockerfile/compose 固定使用
``gunicorn -w 1``（单进程多线程），不要水平扩容多个 worker。
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from flask import (
    Flask,
    Response,
    jsonify,
    render_template,
    request,
)

from .core import BatchManager, MAX_SLOTS

BASE_DIR = Path(__file__).resolve().parent.parent


def _env_path(name: str, default: Path) -> Path:
    return Path(os.environ[name]) if os.environ.get(name) else default


SAMPLES_DIR = _env_path("SAMPLES_DIR", BASE_DIR / "samples")
DATA_DIR = _env_path("DATA_DIR", BASE_DIR / "data")
HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8000"))
# 服务端默认演示延迟（毫秒）；仅当创建批次的请求未显式传 slow_ms 时生效。
# 页面上的“演示读取延迟”输入框会显式传值（默认 0）。
DEFAULT_SLOW_MS = int(os.environ.get("HASH_SLOW_MS", "0") or "0")

manager = BatchManager(data_dir=DATA_DIR, samples_dir=SAMPLES_DIR, max_slots=MAX_SLOTS)


def create_app() -> Flask:
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = 512 * 1024 * 1024  # 单个上传上限 512MiB

    # ------------------------------------------------------------------ pages
    @app.get("/")
    def index() -> Any:
        return render_template("index.html")

    @app.get("/healthz")
    def healthz() -> Any:
        return jsonify({"ok": True, "service": "zip-sha256-batch", **manager.overview()})

    @app.get("/api/config")
    def api_config() -> Any:
        return jsonify(
            {
                "max_slots": manager.max_slots,
                "samples_dir": str(manager.samples_dir),
                "data_dir": str(manager.data_dir),
                "upload_max_bytes": app.config["MAX_CONTENT_LENGTH"],
            }
        )

    # ----------------------------------------------------------------- library
    @app.get("/api/samples")
    def api_samples() -> Any:
        return jsonify({"samples": manager.list_samples()})

    @app.get("/api/uploads")
    def api_uploads() -> Any:
        return jsonify({"uploads": manager.list_uploads()})

    @app.post("/api/uploads")
    def api_upload() -> Any:
        if "file" not in request.files:
            return jsonify({"error": "请使用 multipart 字段 file 上传 ZIP"}), 400
        uploaded = request.files["file"]
        if not uploaded.filename:
            return jsonify({"error": "上传文件缺少文件名"}), 400
        try:
            info = manager.save_upload(uploaded.filename, uploaded.stream)
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        except OSError as exc:
            return jsonify({"error": f"保存上传文件失败：{exc}"}), 500
        return jsonify({"ok": True, "package": info}), 201

    # ------------------------------------------------------------------ batches
    @app.post("/api/batches")
    def api_create_batch() -> Any:
        payload = request.get_json(silent=True) or {}
        selections = payload.get("packages") or []
        if not isinstance(selections, list):
            return jsonify({"error": "packages 必须是数组"}), 400
        norm: list[dict[str, Any]] = []
        for sel in selections:
            if not isinstance(sel, dict) or not sel.get("ref"):
                return jsonify({"error": "每个选择项必须包含 ref"}), 400
            norm.append({"ref": str(sel["ref"]), "faults": sel.get("faults")})
        try:
            slow_ms = payload.get("slow_ms")
            if slow_ms is None:
                slow_ms = DEFAULT_SLOW_MS
            batch = manager.create_batch(norm, slow_ms=slow_ms)
        except (FileNotFoundError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400
        except Exception as exc:  # zipfile.BadZipFile 等
            return jsonify({"error": f"无法读取 ZIP 包：{type(exc).__name__}: {exc}"}), 400
        return jsonify(manager.batch_snapshot(batch.id)), 201

    @app.get("/api/batches/<batch_id>")
    def api_get_batch(batch_id: str) -> Any:
        try:
            return jsonify(manager.batch_snapshot(batch_id))
        except KeyError:
            return jsonify({"error": f"批次不存在：{batch_id}"}), 404

    @app.post("/api/batches/<batch_id>/retry-failed")
    def api_retry_all(batch_id: str) -> Any:
        try:
            result = manager.retry_failed(batch_id)
            return jsonify({"ok": True, **result, "batch": manager.batch_snapshot(batch_id)})
        except KeyError:
            return jsonify({"error": f"批次不存在：{batch_id}"}), 404

    @app.post("/api/batches/<batch_id>/packages/<package_id>/retry")
    def api_retry_package(batch_id: str, package_id: str) -> Any:
        try:
            result = manager.retry_failed(batch_id, package_id=package_id)
            return jsonify({"ok": True, **result, "batch": manager.batch_snapshot(batch_id)})
        except KeyError:
            return jsonify({"error": "批次或包不存在"}), 404

    @app.post(
        "/api/batches/<batch_id>/packages/<package_id>/items/<item_id>/retry"
    )
    def api_retry_item(batch_id: str, package_id: str, item_id: str) -> Any:
        try:
            result = manager.retry_failed(
                batch_id, package_id=package_id, item_id=item_id
            )
            if result["requeued"] == 0:
                return jsonify({"error": "该文件不是失败状态，无需补算"}), 409
            return jsonify({"ok": True, **result, "batch": manager.batch_snapshot(batch_id)})
        except KeyError:
            return jsonify({"error": "批次、包或文件不存在"}), 404

    # ----------------------------------------------------------------- handoff
    @app.post("/api/batches/<batch_id>/packages/<package_id>/transfer")
    def api_transfer_package(batch_id: str, package_id: str) -> Any:
        """把选中的单个 ZIP 包转交到一个新的接手批次（幂等）。"""
        try:
            result = manager.transfer_package(batch_id, package_id)
        except KeyError:
            return jsonify({"error": "批次或包不存在"}), 404
        except PermissionError as exc:
            return jsonify({"error": str(exc), "code": "BATCH_MUST_KEEP_ONE"}), 409
        status = 200 if result.get("idempotent") else 201
        return jsonify({"ok": True, **result}), status

    # ---------------------------------------------------------------- manifests
    @app.get("/api/batches/<batch_id>/packages/<package_id>/manifest")
    def api_manifest(batch_id: str, package_id: str) -> Any:
        fmt = request.args.get("format", "json")
        if fmt not in ("json", "text"):
            return jsonify({"error": "format 仅支持 json 或 text"}), 400
        try:
            body, mimetype, download_name = manager.manifest_bytes(batch_id, package_id, fmt)
        except KeyError:
            return jsonify({"error": "批次或包不存在"}), 404
        except PermissionError as exc:
            return jsonify({"error": str(exc), "code": "MANIFEST_NOT_READY"}), 409
        return Response(
            body,
            mimetype=mimetype,
            headers={"Content-Disposition": f'attachment; filename="{download_name}"'},
        )

    # ----------------------------------------------------------------- errors
    @app.errorhandler(413)
    def too_large(_exc: Any) -> Any:
        return jsonify({"error": "上传文件超过 512MiB 限制"}), 413

    @app.errorhandler(500)
    def internal_error(exc: Any) -> Any:  # pragma: no cover - 兜底
        return jsonify({"error": f"服务器内部错误：{exc}"}), 500

    return app


app = create_app()


if __name__ == "__main__":
    # 本地直跑使用 Flask 多线程；生产容器走 gunicorn（见 Dockerfile）。
    app.run(host=HOST, port=PORT, threaded=True, debug=False)
