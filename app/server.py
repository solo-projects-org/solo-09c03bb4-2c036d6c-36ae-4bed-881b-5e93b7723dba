"""Flask application: upload WARC volumes, choose revisits, download a package.

Run locally with ``python wsgi.py`` or under gunicorn via ``wsgi:app``.
A small JSON API is mounted under ``/api/sessions`` for scripting.
"""

from __future__ import annotations

import os
from typing import Any, Dict, List, Optional

from flask import (
    Flask,
    abort,
    jsonify,
    redirect,
    render_template,
    request,
    send_file,
    url_for,
)

from .core import (
    CoreError,
    SessionStore,
    build_package,
    open_session,
    valid_sid,
)
from .digestutil import normalize_record_id, short_id
from .sample_data import DEMO_LABELS, DEMO_SELECTION, load_demo_set

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_DATA_DIR = os.path.join(PROJECT_ROOT, "data")


def create_app(base_dir: Optional[str] = None) -> Flask:
    app = Flask(__name__)
    app.config["DATA_DIR"] = base_dir or os.environ.get("DATA_DIR") or DEFAULT_DATA_DIR
    # Very large WARC uploads are expected (300 MiB+ bodies); do not cap.
    app.config["MAX_CONTENT_LENGTH"] = None
    app.config["JSON_AS_ASCII"] = False

    # ------------------------------------------------------------------ utils

    def store_for(sid: str) -> SessionStore:
        if not valid_sid(sid):
            abort(404)
        try:
            return open_session(app.config["DATA_DIR"], sid, create=True)
        except CoreError:
            abort(404)

    def page_context(store: SessionStore) -> Dict[str, Any]:
        meta = store.load_meta()
        index = store.load_index()
        records_map = index.get("records", {})

        records: List[Dict[str, Any]] = []
        for entry in records_map.values():
            row = dict(entry)
            ref_key = entry.get("refers_to_key") or ""
            if entry.get("type") == "revisit":
                if not ref_key:
                    row["ref_state"] = "none"
                elif ref_key in records_map:
                    target = records_map[ref_key]
                    row["ref_state"] = "present"
                    row["ref_cross_volume"] = target.get("volume_id") != entry.get(
                        "volume_id"
                    )
                    row["ref_target_type"] = target.get("type")
                else:
                    row["ref_state"] = "missing"
            else:
                row["ref_state"] = "terminal"
            row["short_id"] = short_id(entry.get("id"), 18)
            row["short_ref"] = short_id(entry.get("refers_to"), 18) if ref_key else ""
            records.append(row)

        selected = set(meta.get("selection") or [])
        report = meta.get("last_report")
        error_keys = set()
        error_record_ids = set()
        if report:
            for err in report.get("errors", []):
                if err.get("record_key"):
                    error_keys.add(err["record_key"])
                for k in err.get("record_keys") or []:
                    error_keys.add(k)
                if err.get("record_id"):
                    error_record_ids.add(err["record_id"])
                for rid in err.get("record_ids") or []:
                    error_record_ids.add(rid)

        revisit_rows = [r for r in records if r.get("type") == "revisit"]
        other_rows = [r for r in records if r.get("type") != "revisit"]

        result = store.current_result()
        return {
            "sid": store.sid,
            "meta": meta,
            "volumes": list(index.get("volumes", [])),
            "records": records,
            "revisit_rows": revisit_rows,
            "other_rows": other_rows,
            "selected": selected,
            "report": report,
            "result": result,
            "error_keys": error_keys,
            "error_record_ids": error_record_ids,
            "demo_labels": DEMO_LABELS,
            "active_nav": "home",
        }

    # ------------------------------------------------------------- basic pages

    @app.get("/healthz")
    def healthz():
        return jsonify({"status": "ok"})

    @app.get("/")
    def index():
        sid = request.args.get("sid")
        if sid and valid_sid(sid):
            return redirect(url_for("session_page", sid=sid))
        store = open_session(app.config["DATA_DIR"], None, create=True)
        resp = redirect(url_for("session_page", sid=store.sid))
        resp.set_cookie("warc_sid", store.sid, httponly=True, samesite="Lax")
        return resp

    @app.get("/s/<sid>")
    def session_page(sid: str):
        store = store_for(sid)
        ctx = page_context(store)
        return render_template("index.html", **ctx)

    # ------------------------------------------------------------ HTML actions

    @app.post("/s/<sid>/upload")
    def upload(sid: str):
        store = store_for(sid)
        with store.lock():
            files = request.files.getlist("files")
            for fs in files:
                if not fs or not fs.filename:
                    continue
                store.add_volume_stream(fs.stream, fs.filename)

            if request.form.get("retry") == "1":
                meta = store.load_meta()
                selection = meta.get("selection") or []
                if selection:
                    build_package(store, selection)
        return redirect(url_for("session_page", sid=sid) + "#report")

    @app.post("/s/<sid>/build")
    def build(sid: str):
        store = store_for(sid)
        ids = request.form.getlist("record_id")
        build_package(store, ids)
        return redirect(url_for("session_page", sid=sid) + "#report")

    @app.post("/s/<sid>/retry")
    def retry(sid: str):
        store = store_for(sid)
        meta = store.load_meta()
        build_package(store, meta.get("selection") or [])
        return redirect(url_for("session_page", sid=sid) + "#report")

    @app.post("/s/<sid>/demo/<set_name>")
    def demo(sid: str, set_name: str):
        store = store_for(sid)
        if set_name not in DEMO_LABELS:
            abort(404)
        with store.lock():
            load_demo_set(store, set_name)
            if set_name == "originals":
                # "补齐缺卷": keep the original selection and re-run.
                meta = store.load_meta()
                selection = meta.get("selection") or []
            else:
                selection = DEMO_SELECTION.get(set_name, [])
                if selection:
                    store.save_selection(selection)
            if request.form.get("build", "1") != "0" and selection:
                build_package(store, selection)
        return redirect(url_for("session_page", sid=sid) + "#report")

    @app.post("/s/<sid>/reset")
    def reset(sid: str):
        store = store_for(sid)
        with store.lock():
            store.reset()
        return redirect(url_for("session_page", sid=sid))

    @app.get("/s/<sid>/download")
    def download(sid: str):
        store = store_for(sid)
        result = store.current_result()
        if not result:
            abort(404)
        return send_file(
            result["path"],
            as_attachment=True,
            download_name=result["download_name"],
            mimetype="application/warc",
        )

    # -------------------------------------------------------------- JSON API

    @app.post("/api/sessions")
    def api_create_session():
        store = open_session(app.config["DATA_DIR"], None, create=True)
        return jsonify(
            {
                "sid": store.sid,
                "page_url": url_for("session_page", sid=store.sid, _external=True),
                "state_url": url_for("api_state", sid=store.sid, _external=True),
            }
        )

    @app.get("/api/sessions/<sid>")
    def api_state(sid: str):
        store = store_for(sid)
        meta = store.load_meta()
        index = store.load_index()
        result = store.current_result()
        return jsonify(
            {
                "sid": sid,
                "selection": meta.get("selection") or [],
                "volumes": index.get("volumes", []),
                "records": list(index.get("records", {}).values()),
                "last_report": meta.get("last_report"),
                "download_url": (
                    url_for("download", sid=sid, _external=True) if result else None
                ),
            }
        )

    @app.post("/api/sessions/<sid>/volumes")
    def api_upload(sid: str):
        store = store_for(sid)
        files = request.files.getlist("files") or request.files.getlist("file")
        if not files:
            return jsonify({"ok": False, "error": "没有收到 files 多部分文件字段"}), 400
        uploaded = []
        with store.lock():
            for fs in files:
                if not fs or not fs.filename:
                    continue
                vol = store.add_volume_stream(fs.stream, fs.filename)
                uploaded.append(
                    {"id": vol["id"], "filename": vol["filename"], "size": vol["size"]}
                )
        return jsonify({"ok": True, "uploaded": uploaded})

    @app.post("/api/sessions/<sid>/demo")
    def api_demo(sid: str):
        store = store_for(sid)
        payload = request.get_json(silent=True) or {}
        set_name = payload.get("set") or request.form.get("set") or "good"
        if set_name not in DEMO_LABELS:
            return jsonify({"ok": False, "error": f"未知演示集合 {set_name}"}), 404
        with store.lock():
            vols = load_demo_set(store, set_name)
            selection = DEMO_SELECTION.get(set_name, [])
            if selection:
                store.save_selection(selection)
            report = None
            if payload.get("build", True):
                report = build_package(store, selection)
        return jsonify({"ok": True, "volumes": len(vols), "report": report})

    @app.post("/api/sessions/<sid>/build")
    def api_build(sid: str):
        store = store_for(sid)
        payload = request.get_json(silent=True)
        if payload is None:
            ids = request.form.getlist("record_id")
        else:
            ids = payload.get("record_ids") or payload.get("selection") or []
        if isinstance(ids, str):
            ids = [ids]
        report = build_package(store, ids)
        result = store.current_result() if report.get("ok") else None
        status = 200 if report.get("ok") else 422
        return (
            jsonify(
                {
                    "ok": report.get("ok", False),
                    "report": report,
                    "download_url": (
                        url_for("download", sid=sid, _external=True) if result else None
                    ),
                }
            ),
            status,
        )

    @app.get("/api/sessions/<sid>/download")
    def api_download(sid: str):
        return download(sid)

    @app.delete("/api/sessions/<sid>")
    def api_reset(sid: str):
        store = store_for(sid)
        with store.lock():
            store.reset()
        return jsonify({"ok": True})

    return app
