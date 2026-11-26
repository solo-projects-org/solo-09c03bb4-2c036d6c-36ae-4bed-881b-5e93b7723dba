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
    add_bad_region,
    build_package,
    list_bad_regions,
    open_session,
    remove_bad_region,
    valid_sid,
)
from .digestutil import normalize_record_id, short_id
from .sample_data import DEMO_LABELS, DEMO_SELECTION, load_demo_set

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_DATA_DIR = os.path.join(PROJECT_ROOT, "data")


def _demo_bad_region(store: SessionStore, volume: Dict[str, Any]) -> Dict[str, Any]:
    """Register a deterministic bad region inside the demo revisit volume.

    The range is computed from the record's real byte extent (WARC header
    length + data-block length from the index) rather than being hard-coded,
    so if the sample generator changes, the demo still hits a record.
    """
    from .core import read_record_extent
    from .digestutil import normalize_record_id as _norm
    from .sample_data import REV_HOME

    index = store.load_index()
    entry = index["records"].get(_norm(REV_HOME))
    if entry:
        loc = next(
            (
                l
                for l in entry.get("locations") or []
                if l.get("volume_id") == volume["id"]
            ),
            None,
        )
        if loc:
            header_len = loc.get("header_len")
            block_len = loc.get("block_len")
            if not isinstance(header_len, int) or not isinstance(block_len, int):
                header_len, block_len = read_record_extent(
                    store.volume_path(volume), int(loc["offset"])
                )
            block_start = int(loc["offset"]) + header_len
            start = block_start + min(10, max(0, block_len - 8))
            end = min(block_start + block_len, start + 8)
            if end > start:
                return add_bad_region(
                    store,
                    volume["id"],
                    start,
                    end,
                    "演示：复访卷内一段模拟坏区（数据块）",
                )
    # Fallback: a small range at the very start of the file.
    return add_bad_region(store, volume["id"], 0, min(8, volume["size"]), "演示坏区")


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
        bad_regions = list_bad_regions(store)
        regions_by_volume: Dict[str, List[Dict[str, Any]]] = {}
        for region in bad_regions:
            regions_by_volume.setdefault(region["volume_id"], []).append(region)
        damaged_roots = set()
        damaged_record_keys = set()
        if report:
            for affected in report.get("affected_revisits") or []:
                if affected.get("record_key"):
                    damaged_roots.add(affected["record_key"])
            for hit in report.get("damage_hits") or []:
                if hit.get("record_key"):
                    damaged_record_keys.add(hit["record_key"])
        chain_rows = []
        for chain in (report or {}).get("damage_chains") or []:
            chain_rows.append(
                {
                    "root_id": chain.get("root_id"),
                    "root_key": chain.get("root_key"),
                    "rows": chain.get("chain") or [],
                }
            )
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
            "error_keys": error_keys | damaged_record_keys,
            "error_record_ids": error_record_ids,
            "bad_regions": bad_regions,
            "regions_by_volume": regions_by_volume,
            "damaged_roots": damaged_roots,
            "damage_chain_rows": chain_rows,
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
        ctx["notice"] = {
            "region_added": request.args.get("region_added") or "",
            "region_removed": request.args.get("region_removed") or "",
            "damage_error": request.args.get("damage_error") or "",
        }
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

    # ------------------------------------------------------ bad-region actions

    def _parse_offset(raw: str, label: str) -> int:
        text = (raw or "").strip().replace("_", "")
        if not text:
            raise CoreError(f"{label}不能为空（字节偏移从 0 起算）")
        try:
            if text.lower().startswith("0x"):
                value = int(text, 16)
            else:
                value = int(text, 10)
        except ValueError:
            raise CoreError(f"{label}不是合法整数：{raw}")
        return value

    @app.post("/s/<sid>/damage")
    def damage_add(sid: str):
        store = store_for(sid)
        volume_id = request.form.get("volume_id") or ""
        note = request.form.get("note") or ""
        try:
            start = _parse_offset(request.form.get("start", ""), "起点偏移")
            end = _parse_offset(request.form.get("end", ""), "终点偏移")
            region = add_bad_region(store, volume_id, start, end, note)
            target = url_for(
                "session_page", sid=sid, region_added=region["id"]
            ) + "#damage"
            return redirect(target)
        except CoreError as exc:
            target = url_for(
                "session_page", sid=sid, damage_error=str(exc)
            ) + "#damage"
            return redirect(target)

    @app.post("/s/<sid>/damage/<region_id>/delete")
    def damage_delete(sid: str, region_id: str):
        store = store_for(sid)
        removed = remove_bad_region(store, region_id)
        target = url_for(
            "session_page",
            sid=sid,
            region_removed=region_id if removed else "",
            damage_error="" if removed else f"没有找到坏区 {region_id}",
        ) + "#damage"
        return redirect(target)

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

    @app.post("/s/<sid>/demo/damage")
    def demo_damage(sid: str):
        """Demo: load the good two volumes, select all, register a bad region,
        then build.  Shows the refusal naming record/volume/region."""
        store = store_for(sid)
        with store.lock():
            load_demo_set(store, "good")
            store.save_selection(DEMO_SELECTION["good"])
        # Registration only takes the damage lock, exactly like the UI form.
        index = store.load_index()
        vol = next(
            (v for v in index["volumes"] if "vol1" in v["filename"]), None
        )
        if vol:
            region = _demo_bad_region(store, vol)
            if request.form.get("build", "1") != "0":
                build_package(store, DEMO_SELECTION["good"])
            target = url_for(
                "session_page", sid=sid, region_added=region["id"]
            ) + "#report"
            return redirect(target)
        return redirect(url_for("session_page", sid=sid) + "#damage")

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
        bad_regions = list_bad_regions(store)
        return jsonify(
            {
                "sid": sid,
                "selection": meta.get("selection") or [],
                "volumes": index.get("volumes", []),
                "records": list(index.get("records", {}).values()),
                "last_report": meta.get("last_report"),
                "bad_regions": bad_regions,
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
        if set_name == "damage":
            with store.lock():
                load_demo_set(store, "good")
                store.save_selection(DEMO_SELECTION["good"])
            index = store.load_index()
            vol = next(
                (v for v in index["volumes"] if "vol1" in v["filename"]), None
            )
            region = _demo_bad_region(store, vol) if vol else None
            report = None
            if payload.get("build", True):
                report = build_package(store, DEMO_SELECTION["good"])
            return jsonify(
                {
                    "ok": True,
                    "volumes": 2,
                    "region": region,
                    "report": report,
                }
            )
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

    # ------------------------------------------------- bad-region JSON API

    def _json_offset(payload: Dict[str, Any], *names: str) -> int:
        for name in names:
            if name in payload and payload[name] is not None:
                value = payload[name]
                if isinstance(value, bool):
                    raise CoreError(f"{name} 必须是整数")
                if isinstance(value, int):
                    return value
                return _parse_offset(str(value), name)
        raise CoreError("必须提供整数 start 与 end（字节偏移，含起不含止）")

    @app.get("/api/sessions/<sid>/damage")
    def api_damage_list(sid: str):
        store = store_for(sid)
        return jsonify(
            {
                "sid": sid,
                "regions": list_bad_regions(store),
            }
        )

    @app.post("/api/sessions/<sid>/damage")
    def api_damage_add(sid: str):
        store = store_for(sid)
        payload = request.get_json(silent=True) or {}
        volume_id = payload.get("volume_id") or request.form.get("volume_id") or ""
        note = payload.get("note") or request.form.get("note") or ""
        try:
            start = _json_offset(payload, "start")
            end = _json_offset(payload, "end")
            region = add_bad_region(store, volume_id, start, end, note)
        except CoreError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400
        return jsonify({"ok": True, "region": region}), 201

    @app.delete("/api/sessions/<sid>/damage/<region_id>")
    def api_damage_delete(sid: str, region_id: str):
        store = store_for(sid)
        if not remove_bad_region(store, region_id):
            return jsonify({"ok": False, "error": f"没有找到坏区 {region_id}"}), 404
        return jsonify({"ok": True, "removed": region_id})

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
