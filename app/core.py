"""Core WARC revisit resolution and hand-over package builder.

The module is intentionally independent of Flask so it can be exercised by
scripts and tests directly.

Memory strategy
---------------
Only metadata (ids, dates, header flags, offsets) is kept in JSON.  HTTP
bodies are streamed in fixed-size chunks into per-session spool files and
streamed again into the output WARC; a 300 MiB body therefore never needs
more than ~64 KiB of RAM at a time.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import secrets
import shutil
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, BinaryIO, Dict, Iterable, List, Optional, Tuple

from warcio.archiveiterator import ArchiveIterator
from warcio.statusandheaders import StatusAndHeaders
from warcio.warcwriter import WARCWriter

from .digestutil import normalize_record_id, parse_digest

CHUNK_SIZE = 64 * 1024
SID_RE = re.compile(r"^[A-Za-z0-9_-]{4,64}$")

# Per-session in-process mutexes.  They are re-entrant so a route may hold
# the session lock and then call ``build_package`` which takes it again.
_rlocks_guard = threading.Lock()
_rlocks: Dict[str, threading.RLock] = {}
_held_sids = threading.local()


def _rlock_for(sid: str) -> "threading.RLock":
    with _rlocks_guard:
        lock = _rlocks.get(sid)
        if lock is None:
            lock = threading.RLock()
            _rlocks[sid] = lock
        return lock

IPD_TOKEN = "identical-payload-digest"

# Content codings that imply the stored bytes are compressed.
COMPRESSED_CODINGS = {
    "gzip",
    "x-gzip",
    "deflate",
    "br",
    "compress",
    "x-compress",
    "zstd",
}


class CoreError(Exception):
    """An expected, user-visible error."""


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_sid() -> str:
    return secrets.token_hex(8)


def valid_sid(sid: str) -> bool:
    return bool(SID_RE.match(sid or ""))


def safe_filename(filename: str) -> str:
    """Minimal filename sanitizer (keeps the original readable name)."""
    filename = os.path.basename(filename or "")
    filename = filename.replace("\\", "_").replace("/", "_")
    filename = re.sub(r"[\x00-\x1f]+", "_", filename)
    filename = filename.strip().strip(".")
    if not filename:
        filename = "upload.warc"
    if not filename.lower().endswith((".warc", ".arc")):
        filename += ".warc"
    return filename


def _sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(CHUNK_SIZE)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _atomic_write_json(path: str, data: Any) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=1)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def _read_json(path: str, default: Any) -> Any:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (FileNotFoundError, json.JSONDecodeError):
        return default


# ---------------------------------------------------------------------------
# HTTP header classification
# ---------------------------------------------------------------------------


def _tokenize_header(value: Optional[str]) -> List[str]:
    if not value:
        return []
    return [t.strip().lower() for t in value.split(",") if t.strip()]


def classify_http_headers(http_headers: Any) -> Optional[Dict[str, Any]]:
    """Return status/coding metadata for a warcio StatusAndHeaders object."""
    if http_headers is None:
        return None

    transfer = http_headers.get_header("Transfer-Encoding") or ""
    encoding = http_headers.get_header("Content-Encoding") or ""

    te_tokens = _tokenize_header(transfer)
    ce_tokens = _tokenize_header(encoding)

    chunked = "chunked" in te_tokens
    # Any transfer coding besides chunked/identity is also unsupported.
    bad_te = any(t not in ("chunked", "identity") for t in te_tokens)
    compressed = any(t in COMPRESSED_CODINGS for t in ce_tokens)
    non_identity_ce = any(t != "identity" for t in ce_tokens)

    status_code = None
    statusline = getattr(http_headers, "statusline", "") or ""
    m = re.match(r"\s*(\d{3})", statusline)
    if m:
        status_code = int(m.group(1))

    content_length = http_headers.get_header("Content-Length")
    try:
        content_length_int = int(content_length) if content_length else None
    except (TypeError, ValueError):
        content_length_int = None

    supported = not chunked and not bad_te and not (compressed or non_identity_ce)

    reasons: List[str] = []
    if chunked:
        reasons.append("chunked")
    if bad_te:
        reasons.append("transfer-coding:" + ",".join(t for t in te_tokens if t not in ("chunked", "identity")))
    if compressed or non_identity_ce:
        reasons.append("content-encoding:" + (encoding or "").strip())

    return {
        "protocol": getattr(http_headers, "protocol", "") or "",
        "statusline": statusline,
        "status_code": status_code,
        "chunked": chunked,
        "bad_transfer_coding": bad_te,
        "transfer_encoding": transfer,
        "content_encoding": encoding,
        "compressed": compressed or non_identity_ce,
        "content_length": content_length_int,
        "supported": supported,
        "reasons": reasons,
    }


# ---------------------------------------------------------------------------
# Session store
# ---------------------------------------------------------------------------


class SessionStore:
    """Owns the on-disk state for one browser session."""

    def __init__(self, base_dir: str, sid: str):
        if not valid_sid(sid):
            raise CoreError("非法的会话编号")
        self.base_dir = os.path.abspath(base_dir)
        self.sid = sid
        self.dir = os.path.join(self.base_dir, "sessions", sid)
        self.volumes_dir = os.path.join(self.dir, "volumes")
        self.bodies_dir = os.path.join(self.dir, "bodies")
        self.output_dir = os.path.join(self.dir, "output")
        self.meta_path = os.path.join(self.dir, "meta.json")
        self.index_path = os.path.join(self.dir, "index.json")
        self.lock_path = os.path.join(self.dir, ".lock")
        for d in (self.dir, self.volumes_dir, self.bodies_dir, self.output_dir):
            os.makedirs(d, exist_ok=True)
        if not os.path.exists(self.meta_path):
            _atomic_write_json(
                self.meta_path,
                {
                    "sid": sid,
                    "created_at": utc_now_iso(),
                    "selection": [],
                    "last_report": None,
                },
            )
        if not os.path.exists(self.index_path):
            _atomic_write_json(self.index_path, {"volumes": [], "records": {}})

    # -- locking -----------------------------------------------------------

    @contextmanager
    def lock(self) -> Iterable[None]:
        """Re-entrant session lock (thread RLock + outer-only flock).

        The RLock serialises threads within the gunicorn worker; the flock
        keeps multiple worker processes honest.  The flock is only taken at
        the outermost nesting of the current thread, avoiding self-deadlock
        on a second file descriptor for the same lock file.
        """
        rlock = _rlock_for(self.sid)
        rlock.acquire()
        held = getattr(_held_sids, "sids", None)
        if held is None:
            held = set()
            _held_sids.sids = held
        outer = self.sid not in held
        lockfh = None
        if outer:
            held.add(self.sid)
            lockfh = open(self.lock_path, "w")
            fcntl.flock(lockfh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            if outer:
                try:
                    fcntl.flock(lockfh.fileno(), fcntl.LOCK_UN)
                    lockfh.close()
                finally:
                    held.discard(self.sid)
            rlock.release()

    # -- json state --------------------------------------------------------

    def load_meta(self) -> Dict[str, Any]:
        return _read_json(
            self.meta_path,
            {"sid": self.sid, "created_at": utc_now_iso(), "selection": [], "last_report": None},
        )

    def save_meta(self, meta: Dict[str, Any]) -> None:
        _atomic_write_json(self.meta_path, meta)

    def load_index(self) -> Dict[str, Any]:
        return _read_json(self.index_path, {"volumes": [], "records": {}})

    def save_index(self, index: Dict[str, Any]) -> None:
        _atomic_write_json(self.index_path, index)

    # -- volumes -----------------------------------------------------------

    def volume_path(self, volume: Dict[str, Any]) -> str:
        return os.path.join(self.volumes_dir, volume["stored_name"])

    def add_volume_stream(
        self, fileobj: BinaryIO, filename: str, scan: bool = True
    ) -> Dict[str, Any]:
        """Stream an uploaded file into the session and index it."""
        safe = safe_filename(filename)
        vid = "v" + uuid.uuid4().hex[:10]
        stored_name = f"{vid}__{safe}"
        dest = os.path.join(self.volumes_dir, stored_name)

        size = 0
        with open(dest, "wb") as out:
            while True:
                chunk = fileobj.read(CHUNK_SIZE)
                if not chunk:
                    break
                out.write(chunk)
                size += len(chunk)
            out.flush()
            os.fsync(out.fileno())

        return self._register_volume(vid, safe, stored_name, dest, size, scan)

    def import_volume_path(self, src: str, filename: Optional[str] = None) -> Dict[str, Any]:
        """Make an existing local file part of the session (hardlink/copy)."""
        safe = safe_filename(filename or os.path.basename(src))
        vid = "v" + uuid.uuid4().hex[:10]
        stored_name = f"{vid}__{safe}"
        dest = os.path.join(self.volumes_dir, stored_name)
        try:
            os.link(src, dest)
        except OSError:
            shutil.copyfile(src, dest)
        return self._register_volume(vid, safe, stored_name, dest, os.path.getsize(dest), True)

    def _register_volume(
        self,
        vid: str,
        safe_name: str,
        stored_name: str,
        dest: str,
        size: int,
        scan: bool,
    ) -> Dict[str, Any]:
        volume: Dict[str, Any] = {
            "id": vid,
            "filename": safe_name,
            "stored_name": stored_name,
            "size": size,
            "uploaded_at": utc_now_iso(),
            "record_count": 0,
            "error": None,
            "warnings": [],
        }

        index = self.load_index()
        if scan:
            try:
                scanned = scan_warc_file(dest, vid, safe_name)
                volume["record_count"] = scanned["record_count"]
                volume["error"] = scanned["error"]
                volume["warnings"] = scanned["warnings"]
                for key, entry in scanned["records"].items():
                    if key in index["records"]:
                        index["records"][key].setdefault("locations", []).append(
                            {"volume_id": vid, "offset": entry["offset"]}
                        )
                    else:
                        index["records"][key] = entry
            except Exception as exc:  # pragma: no cover - defensive boundary
                volume["error"] = f"扫描卷失败：{exc}"

        index["volumes"].append(volume)
        self.save_index(index)
        return volume

    # -- selection ---------------------------------------------------------

    def save_selection(self, keys: List[str]) -> List[str]:
        meta = self.load_meta()
        index = self.load_index()
        known = index["records"]
        normalized: List[str] = []
        for raw in keys:
            key = normalize_record_id(raw)
            if key and key in known and key not in normalized:
                normalized.append(key)
        meta["selection"] = normalized
        self.save_meta(meta)
        return normalized

    # -- download ----------------------------------------------------------

    def current_result(self) -> Optional[Dict[str, Any]]:
        meta = self.load_meta()
        report = meta.get("last_report") or {}
        result = report.get("result")
        if not result:
            return None
        path = os.path.join(self.output_dir, result["stored_name"])
        if not os.path.exists(path):
            return None
        result = dict(result)
        result["path"] = path
        return result

    def reset(self) -> None:
        """Remove all session artifacts and re-initialise state."""
        root = self.dir
        for name in os.listdir(root):
            path = os.path.join(root, name)
            if name == ".lock":
                continue
            if os.path.isdir(path):
                shutil.rmtree(path, ignore_errors=True)
            else:
                try:
                    os.remove(path)
                except OSError:
                    pass
        for d in (self.volumes_dir, self.bodies_dir, self.output_dir):
            os.makedirs(d, exist_ok=True)
        _atomic_write_json(
            self.meta_path,
            {"sid": self.sid, "created_at": utc_now_iso(), "selection": [], "last_report": None},
        )
        _atomic_write_json(self.index_path, {"volumes": [], "records": {}})


# ---------------------------------------------------------------------------
# Session discovery
# ---------------------------------------------------------------------------


def open_session(base_dir: str, sid: Optional[str], create: bool = True) -> SessionStore:
    if sid and valid_sid(sid):
        store = SessionStore(base_dir, sid)
        if create or os.path.exists(store.meta_path):
            return store
    if not create:
        raise CoreError("会话不存在")
    # Try a few random ids (collision is astronomically unlikely).
    for _ in range(5):
        candidate = new_sid()
        store = SessionStore(base_dir, candidate)
        return store
    raise CoreError("无法创建会话")  # pragma: no cover


# ---------------------------------------------------------------------------
# WARC scanning / indexing
# ---------------------------------------------------------------------------


class VolumeFormatError(Exception):
    pass


def scan_warc_file(path: str, volume_id: str, volume_name: str) -> Dict[str, Any]:
    """Read metadata for every record without retaining any body in memory."""
    records: Dict[str, Dict[str, Any]] = {}
    warnings: List[str] = []
    error: Optional[str] = None
    count = 0

    with open(path, "rb") as fh:
        magic = fh.read(2)
        if magic == b"\x1f\x8b":
            raise VolumeFormatError(
                "检测到 gzip 压缩的 WARC；本工具只接收未压缩的 WARC 1.1 文件"
            )
        fh.seek(0)

        try:
            iterator = ArchiveIterator(fh)
            for record in iterator:
                offset = iterator.offset
                try:
                    entry = _index_one_record(record, offset, volume_id, volume_name)
                except Exception as exc:  # keep scanning other records
                    warnings.append(f"偏移 {offset} 的记录解析不完整：{exc}")
                    continue
                if not entry["key"]:
                    warnings.append(f"偏移 {offset} 的记录缺少 WARC-Record-ID，已跳过")
                    continue
                # Primary location embedded for convenience; the canonical
                # list lives in ``locations``.
                entry["locations"] = [{"volume_id": volume_id, "offset": offset}]
                records[entry["key"]] = entry
                count += 1
        except Exception as exc:
            error = f"WARC 解析中断（已保留前面的 {count} 条记录）：{exc}"

    return {"records": records, "record_count": count, "error": error, "warnings": warnings}


def _index_one_record(
    record: Any, offset: int, volume_id: str, volume_name: str
) -> Dict[str, Any]:
    rh = record.rec_headers

    def h(name: str) -> Optional[str]:
        return rh.get_header(name)

    record_id = h("WARC-Record-ID") or ""
    key = normalize_record_id(record_id)
    rec_type = (record.rec_type or h("WARC-Type") or "").strip().lower()
    profile = h("WARC-Profile") or ""
    profile_l = profile.lower()
    is_ipd = IPD_TOKEN in profile_l

    http_info = classify_http_headers(getattr(record, "http_headers", None))

    entry: Dict[str, Any] = {
        "key": key,
        "id": record_id,
        "type": rec_type,
        "date": h("WARC-Date") or "",
        "uri": h("WARC-Target-URI") or "",
        "profile": profile,
        "ipd": is_ipd,
        "refers_to": h("WARC-Refers-To") or "",
        "refers_to_key": normalize_record_id(h("WARC-Refers-To")),
        "refers_to_target_uri": h("WARC-Refers-To-Target-URI") or "",
        "refers_to_date": h("WARC-Refers-To-Date") or "",
        "payload_digest": h("WARC-Payload-Digest") or "",
        "ip_address": h("WARC-IP-Address") or "",
        "content_type": h("Content-Type") or "",
        "volume_id": volume_id,
        "volume_name": volume_name,
        "offset": offset,
        "http": http_info,
    }
    entry["selectable"] = bool(key and rec_type == "revisit" and is_ipd)
    entry["processable"] = bool(
        entry["selectable"] and (http_info is None or http_info["supported"])
    )
    return entry


# ---------------------------------------------------------------------------
# Random-access record reading
# ---------------------------------------------------------------------------


@contextmanager
def record_stream(path: str, offset: int) -> Iterable[Any]:
    """Yield one parsed record positioned at its content and close cleanly."""
    fh = open(path, "rb")
    iterator = None
    try:
        fh.seek(offset)
        iterator = ArchiveIterator(fh)
        record = next(iterator)
        yield record
    finally:
        if iterator is not None:
            try:
                iterator.close()
            except Exception:
                pass
        fh.close()


# ---------------------------------------------------------------------------
# Build pipeline
# ---------------------------------------------------------------------------


def _err(
    code: str,
    message: str,
    *,
    record: Optional[Dict[str, Any]] = None,
    record_id: Optional[str] = None,
    record_key: Optional[str] = None,
    **extra: Any,
) -> Dict[str, Any]:
    out: Dict[str, Any] = {"code": code, "message": message}
    if record is not None:
        out["record_id"] = record.get("id", "")
        out["record_key"] = record.get("key", "")
    if record_id is not None:
        out["record_id"] = record_id
    if record_key is not None:
        out["record_key"] = record_key
    out.update(extra)
    return out


def _dedupe_errors(errors: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    seen: Dict[Tuple[Any, ...], Dict[str, Any]] = {}
    order: List[Tuple[Any, ...]] = []
    for err in errors:
        if err.get("code") == "reference-cycle":
            # The same cycle may be reported from every selected node in it.
            sig: Tuple[Any, ...] = (
                "reference-cycle-set",
                frozenset(err.get("record_keys") or []),
            )
        else:
            sig = (
                err.get("code"),
                err.get("record_key"),
                err.get("missing_key"),
                tuple(err.get("record_keys") or []),
            )
        if sig not in seen:
            seen[sig] = err
            order.append(sig)
        else:
            old = seen[sig]
            roots = set(old.get("root_keys") or [])
            roots.update(err.get("root_keys") or [])
            if roots:
                old["root_keys"] = sorted(roots)
    return [seen[s] for s in order]


def build_package(store: SessionStore, selected_raw: Iterable[str]) -> Dict[str, Any]:
    """Validate every selected revisit and produce the downloadable WARC.

    The operation is all-or-nothing: ``last_report.result`` is only set when
    zero errors were found and the output file was fully written and renamed.
    """
    with store.lock():
        meta = store.load_meta()
        index = store.load_index()
        records = index["records"]
        volumes_by_id = {v["id"]: v for v in index["volumes"]}

        # Normalize + dedupe the requested selection.
        requested: List[str] = []
        for raw in selected_raw:
            key = normalize_record_id(raw)
            if key and key not in requested:
                requested.append(key)
        meta["selection"] = requested
        store.save_meta(meta)

        # Clear stale spool bodies / staging files.
        for folder in (store.bodies_dir,):
            for name in os.listdir(folder):
                p = os.path.join(folder, name)
                if os.path.isfile(p):
                    try:
                        os.remove(p)
                    except OSError:
                        pass
        for name in os.listdir(store.output_dir):
            if name.endswith(".tmp") or name.startswith(".staging"):
                try:
                    os.remove(os.path.join(store.output_dir, name))
                except OSError:
                    pass

        errors: List[Dict[str, Any]] = []
        warnings: List[Dict[str, Any]] = []

        if not requested:
            errors.append({"code": "empty-selection", "message": "没有勾选任何复访记录"})

        # ---- phase 1: resolve reference chains ---------------------------
        plans: Dict[str, Dict[str, Any]] = {}
        clean_roots: List[str] = []

        for root_key in requested:
            root_errors_before = len(errors)
            if root_key not in records:
                errors.append(
                    _err(
                        "missing-selected-record",
                        f"勾选的记录 {root_key} 不在任何已上传卷中，请重新上传包含该记录的卷",
                        record_id=root_key,
                        record_key=root_key,
                        root_keys=[root_key],
                    )
                )
                continue

            chain: List[str] = []
            seen_pos: Dict[str, int] = {}
            cur = root_key
            terminal: Optional[str] = None
            chain_failed = False

            while True:
                if cur in seen_pos:
                    cyc_start = seen_pos[cur]
                    cycle_keys = chain[cyc_start:] + [cur]
                    cycle_ids = [
                        records[k]["id"] if k in records else k for k in cycle_keys[:-1]
                    ]
                    errors.append(
                        _err(
                            "reference-cycle",
                            "WARC-Refers-To 引用成环："
                            + " → ".join(cycle_ids + [cycle_ids[0] if cycle_ids else cur]),
                            record_key=cycle_keys[0],
                            record_id=records.get(cycle_keys[0], {}).get("id", cur),
                            record_keys=cycle_keys[:-1],
                            record_ids=cycle_ids,
                            root_keys=[root_key],
                        )
                    )
                    chain_failed = True
                    break

                if cur not in records:
                    referrer_key = chain[-1] if chain else root_key
                    referrer = records.get(referrer_key)
                    errors.append(
                        _err(
                            "missing-reference",
                            (
                                f"记录 {referrer['id'] if referrer else referrer_key} 的 "
                                f"WARC-Refers-To 指向 {cur}，但所有已上传卷中均无此记录"
                                "（通常是缺少原卷，补齐后按原选择重试即可）"
                            ),
                            record=referrer,
                            missing_key=cur,
                            missing_id=cur,
                            root_keys=[root_key],
                        )
                    )
                    chain_failed = True
                    break

                seen_pos[cur] = len(chain)
                entry = records[cur]
                chain.append(cur)

                http_info = entry.get("http")
                if http_info and not http_info.get("supported", True):
                    reason_text = "、".join(http_info.get("reasons") or ["编码不受支持"])
                    errors.append(
                        _err(
                            "unsupported-http-coding",
                            f"记录 {entry['id']} 的 HTTP 响应为分块或压缩内容（{reason_text}），"
                            "本工具只处理未分块、未压缩的响应",
                            record=entry,
                            coding_reasons=http_info.get("reasons"),
                            root_keys=[root_key],
                        )
                    )
                    chain_failed = True
                    # Keep walking so cycles / missing links are also reported.

                rtype = entry.get("type")
                if rtype == "response":
                    terminal = cur
                    break

                if rtype != "revisit":
                    errors.append(
                        _err(
                            "unsupported-record-type",
                            f"记录 {entry['id']} 的类型是 {rtype or '未知'}，"
                            "WARC-Refers-To 链必须终止于 response 记录",
                            record=entry,
                            root_keys=[root_key],
                        )
                    )
                    chain_failed = True
                    break

                if not entry.get("ipd"):
                    errors.append(
                        _err(
                            "unsupported-revisit-profile",
                            f"复访记录 {entry['id']} 的 Profile 为 "
                            f"{entry.get('profile') or '(空)'}，本工具只处理 "
                            "identical-payload-digest 复访",
                            record=entry,
                            root_keys=[root_key],
                        )
                    )
                    chain_failed = True
                    break

                ref_key = entry.get("refers_to_key") or ""
                if not ref_key:
                    errors.append(
                        _err(
                            "missing-refers-to-header",
                            f"复访记录 {entry['id']} 缺少 WARC-Refers-To 头，无法找到正文",
                            record=entry,
                            root_keys=[root_key],
                        )
                    )
                    chain_failed = True
                    break
                cur = ref_key

            plans[root_key] = {
                "chain": chain,
                "terminal": terminal,
                "failed": chain_failed,
            }
            if not chain_failed and terminal:
                clean_roots.append(root_key)
            elif root_errors_before == len(errors):
                # Defensive: a chain marked failed without a specific error.
                errors.append(
                    _err(
                        "unresolved-chain",
                        f"复访记录 {records[root_key]['id']} 的引用链无法解析",
                        record=records[root_key],
                        root_keys=[root_key],
                    )
                )

        # ---- phase 2: extract each unique terminal body ------------------
        terminals: Dict[str, Dict[str, Any]] = {}
        needed_terminals = {
            plans[r]["terminal"] for r in clean_roots if plans[r].get("terminal")
        }

        # Work out which digest algorithms must be streamed for each terminal.
        algos_by_terminal: Dict[str, set] = {}
        for root_key in clean_roots:
            plan = plans[root_key]
            tkey = plan["terminal"]
            algos_by_terminal.setdefault(tkey, {"sha1"})
            for ckey in plan["chain"][:-1]:  # revisit nodes only
                parsed = parse_digest(records[ckey].get("payload_digest"))
                if parsed:
                    algos_by_terminal[tkey].add(parsed[0])

        for tkey in needed_terminals:
            tentry = records.get(tkey)
            if not tentry:
                continue  # cannot happen: resolution guaranteed existence
            loc = (tentry.get("locations") or [None])[0]
            volume = volumes_by_id.get((loc or {}).get("volume_id"))
            if not volume:
                errors.append(
                    _err(
                        "volume-missing-on-disk",
                        f"正文记录 {tentry['id']} 所在卷已不在会话存储中，请重新上传",
                        record=tentry,
                    )
                )
                continue
            vpath = store.volume_path(volume)
            if not os.path.exists(vpath):
                errors.append(
                    _err(
                        "volume-file-missing",
                        f"正文记录 {tentry['id']} 所在卷文件 {volume['filename']} "
                        "已丢失，请重新上传该卷",
                        record=tentry,
                    )
                )
                continue

            safe_body_name = hashlib.sha256(tkey.encode("utf-8")).hexdigest()[:32] + ".body"
            body_path = os.path.join(store.bodies_dir, safe_body_name)
            hashers = {algo: hashlib.new(algo) for algo in algos_by_terminal.get(tkey, {"sha1"}) if _hashlib_supports(algo)}
            size = 0
            try:
                with record_stream(vpath, loc["offset"]) as prec:
                    stream = prec.raw_stream
                    with open(body_path, "wb") as out:
                        while True:
                            chunk = stream.read(CHUNK_SIZE)
                            if not chunk:
                                break
                            out.write(chunk)
                            size += len(chunk)
                            for h in hashers.values():
                                h.update(chunk)
            except Exception as exc:
                errors.append(
                    _err(
                        "body-read-failed",
                        f"读取正文记录 {tentry['id']} 的正文失败：{exc}",
                        record=tentry,
                    )
                )
                continue

            terminals[tkey] = {
                "path": body_path,
                "size": size,
                "digests": {algo: h.digest() for algo, h in hashers.items()},
            }

        # ---- phase 3: verify every revisit declaration -------------------
        for root_key in clean_roots:
            plan = plans[root_key]
            tkey = plan["terminal"]
            extracted = terminals.get(tkey)
            if extracted is None:
                # Extraction already produced an error.
                continue
            for ckey in plan["chain"][:-1]:
                centry = records[ckey]
                declaration = centry.get("payload_digest") or ""
                if not declaration.strip():
                    errors.append(
                        _err(
                            "digest-declaration-missing",
                            f"复访记录 {centry['id']} 没有声明 WARC-Payload-Digest，"
                            "无法确认正文一致",
                            record=centry,
                            root_keys=[root_key],
                        )
                    )
                    continue
                parsed = parse_digest(declaration)
                if parsed is None:
                    errors.append(
                        _err(
                            "digest-declaration-invalid",
                            f"复访记录 {centry['id']} 的摘要声明无法识别：{declaration}",
                            record=centry,
                            root_keys=[root_key],
                        )
                    )
                    continue
                algo, wanted = parsed
                actual_raw = extracted["digests"].get(algo)
                if actual_raw is None:
                    errors.append(
                        _err(
                            "digest-algorithm-unsupported",
                            f"复访记录 {centry['id']} 使用了当前环境不支持的摘要算法 {algo}",
                            record=centry,
                            root_keys=[root_key],
                        )
                    )
                    continue
                import hmac

                if not hmac.compare_digest(wanted, actual_raw):
                    from .digestutil import bytes_to_base32_sha1, bytes_to_hex_sha1

                    if algo == "sha1":
                        actual_b32 = bytes_to_base32_sha1(actual_raw)
                        actual_hex = bytes_to_hex_sha1(actual_raw)
                        actual_text = f"{actual_b32}（十六进制 {actual_hex}）"
                    else:
                        actual_text = f"{algo}:" + actual_raw.hex()
                    errors.append(
                        _err(
                            "digest-mismatch",
                            f"复访记录 {centry['id']} 声明的 {declaration} 与正文实际摘要 "
                            f"{actual_text} 不一致",
                            record=centry,
                            expected=declaration,
                            actual=actual_text,
                            root_keys=[root_key],
                        )
                    )

        errors = _dedupe_errors(errors)

        report: Dict[str, Any] = {
            "ran_at": utc_now_iso(),
            "requested": requested,
            "record_count": len(requested),
            "ok": False,
            "errors": errors,
            "warnings": warnings,
            "result": None,
        }

        if errors:
            meta["last_report"] = report
            store.save_meta(meta)
            return report

        # ---- phase 4: stream restored response records into WARC 1.1 -----
        staging_name = f".staging-{uuid.uuid4().hex}.warc"
        staging_path = os.path.join(store.output_dir, staging_name)
        final_name = "handover.warc"
        final_path = os.path.join(store.output_dir, final_name)

        written = 0
        total_body_bytes = 0
        try:
            with open(staging_path, "wb") as outfh:
                writer = WARCWriter(outfh, gzip=False, warc_version="1.1")

                for root_key in requested:
                    root_entry = records[root_key]
                    plan = plans[root_key]
                    tkey = plan["terminal"]
                    extracted = terminals[tkey]
                    body_size = extracted["size"]
                    total_body_bytes += body_size

                    http_headers, source_warc_headers = _load_output_headers(
                        store, root_entry, records, tkey, warnings, root_key
                    )

                    if http_headers is None:
                        http_headers = StatusAndHeaders(
                            "200 OK",
                            [("Content-Length", str(body_size))],
                            protocol="HTTP/1.1",
                        )
                        warnings.append(
                            {
                                "code": "headers-generated",
                                "message": (
                                    f"复访记录 {root_entry['id']} 与正文记录 "
                                    f"{records[tkey]['id']} 均无 HTTP 响应头，"
                                    "已生成仅含状态行与 Content-Length 的响应头"
                                ),
                                "record_key": root_key,
                            }
                        )

                    # Make the HTTP message independently readable: its
                    # Content-Length must describe the restored body and be
                    # unambiguous even if the source had duplicate headers.
                    while http_headers.remove_header("Content-Length"):
                        pass
                    http_headers.add_header("Content-Length", str(body_size))

                    warc_headers_dict: Dict[str, str] = {
                        "WARC-Type": "response",
                        "WARC-Record-ID": root_entry["id"],
                        "WARC-Date": root_entry.get("date") or utc_now_iso(),
                    }
                    if root_entry.get("uri"):
                        warc_headers_dict["WARC-Target-URI"] = root_entry["uri"]
                    ip = root_entry.get("ip_address") or ""
                    if ip:
                        warc_headers_dict["WARC-IP-Address"] = ip
                    decl = root_entry.get("payload_digest") or ""
                    if decl:
                        warc_headers_dict["WARC-Payload-Digest"] = decl

                    bodyfh = open(extracted["path"], "rb")
                    try:
                        record = writer.create_warc_record(
                            root_entry.get("uri") or "",
                            "response",
                            payload=bodyfh,
                            length=body_size,
                            http_headers=http_headers,
                            warc_headers_dict=warc_headers_dict,
                        )
                        writer.write_record(record)
                    finally:
                        bodyfh.close()
                    written += 1

                outfh.flush()
                os.fsync(outfh.fileno())

            digest = _sha256_file(staging_path)
            out_size = os.path.getsize(staging_path)
            os.replace(staging_path, final_path)

            result = {
                "stored_name": final_name,
                "download_name": f"handover-{store.sid[:8]}-{written}records.warc",
                "record_count": written,
                "body_bytes": total_body_bytes,
                "size": out_size,
                "sha256": digest,
                "built_at": utc_now_iso(),
            }
            report["ok"] = True
            report["result"] = result
            meta["last_report"] = report
            store.save_meta(meta)
            return report

        except Exception as exc:
            # Any failure means no downloadable package.
            if os.path.exists(staging_path):
                try:
                    os.remove(staging_path)
                except OSError:
                    pass
            report["errors"].append(
                {"code": "output-write-failed", "message": f"生成 WARC 整包失败：{exc}"}
            )
            meta["last_report"] = report
            store.save_meta(meta)
            return report


def _hashlib_supports(algo: str) -> bool:
    try:
        hashlib.new(algo)
        return True
    except (ValueError, TypeError):
        return False


def _load_output_headers(
    store: SessionStore,
    root_entry: Dict[str, Any],
    records: Dict[str, Any],
    terminal_key: str,
    warnings: List[Dict[str, Any]],
    root_key: str,
) -> Tuple[Any, Any]:
    """Return the HTTP headers to preserve for the selected revisit.

    Re-read from disk so formatting/values come straight from warcio's
    parser.  Fall back to the terminal record's headers only if the revisit
    stored none.
    """
    index = store.load_index()
    volumes_by_id = {v["id"]: v for v in index["volumes"]}

    def load_http(entry: Dict[str, Any]) -> Tuple[Any, Any]:
        loc = (entry.get("locations") or [None])[0]
        volume = volumes_by_id.get((loc or {}).get("volume_id"))
        if not volume:
            return None, None
        path = store.volume_path(volume)
        if not os.path.exists(path):
            return None, None
        with record_stream(path, loc["offset"]) as prec:
            return prec.http_headers, prec.rec_headers

    http_headers, source_warc = load_http(root_entry)
    if http_headers is not None:
        return http_headers, source_warc

    terminal = records[terminal_key]
    http_headers, source_warc = load_http(terminal)
    warnings.append(
        {
            "code": "headers-fallback-to-source",
            "message": (
                f"复访记录 {root_entry['id']} 未保存 HTTP 响应头，"
                f"输出记录已沿用正文记录 {terminal['id']} 的响应头"
            ),
            "record_key": root_key,
        }
    )
    return http_headers, source_warc
