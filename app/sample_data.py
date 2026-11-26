"""Generate small, deterministic demo WARC 1.1 volumes.

The same functions power:

* ``samples/make_samples.py`` which writes ``samples/files/*.warc``;
* the web UI's one-click demo buttons (loaded straight into a session);
* the automated test-suite fixtures.

Scenarios
---------
demo-vol1-revisits.warc
    Four identical-payload-digest revisits: direct cross-volume reference,
    revisit -> revisit chain, and same-volume reference.  Also contains the
    "about" original record.
demo-vol2-originals.warc
    Original response records referenced across volumes.
demo-vol3-broken.warc
    Deliberate faults: dangling WARC-Refers-To, a two-record cycle, a wrong
    payload digest, a chunked response and a gzip response.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import os
import tempfile
from typing import Dict, List, Optional

from warcio.statusandheaders import StatusAndHeaders
from warcio.warcwriter import WARCWriter

from .digestutil import bytes_to_base32_sha1

IPD_PROFILE_1_1 = (
    "http://netpreserve.org/warc/1.1/revisit/identical-payload-digest"
)

# Fixed identifiers make the error messages easy to follow in demos/tests.
ORIG_HOME = "<urn:uuid:11111111-0000-4000-8000-000000000001>"
ORIG_NEWS = "<urn:uuid:11111111-0000-4000-8000-000000000002>"
ORIG_ABOUT = "<urn:uuid:11111111-0000-4000-8000-000000000003>"

REV_HOME = "<urn:uuid:22222222-0000-4000-8000-000000000001>"
REV_HOME_LATER = "<urn:uuid:22222222-0000-4000-8000-000000000002>"
REV_NEWS = "<urn:uuid:22222222-0000-4000-8000-000000000003>"
REV_ABOUT = "<urn:uuid:22222222-0000-4000-8000-000000000004>"

BODY_GOOD = "<urn:uuid:33333333-0000-4000-8000-000000000001>"
CHUNKED_SRC = "<urn:uuid:33333333-0000-4000-8000-000000000002>"
GZIP_SRC = "<urn:uuid:33333333-0000-4000-8000-000000000003>"

BAD_DIGEST = "<urn:uuid:44444444-0000-4000-8000-000000000001>"
BAD_MISSING = "<urn:uuid:44444444-0000-4000-8000-000000000002>"
CYCLE_A = "<urn:uuid:44444444-0000-4000-8000-000000000003>"
CYCLE_B = "<urn:uuid:44444444-0000-4000-8000-000000000004>"
BAD_CHUNKED = "<urn:uuid:44444444-0000-4000-8000-000000000005>"
BAD_GZIP = "<urn:uuid:44444444-0000-4000-8000-000000000006>"

MISSING_TARGET = "<urn:uuid:99999999-0000-4000-8000-000000000099>"

HOME_BODY = """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><title>演示首页</title></head>
<body><h1>档案馆演示页面</h1><p>这是原始卷中的首页正文。</p></body></html>
""".encode("utf-8")

NEWS_BODY = (
    "新闻正文：离线阅览室系统完成 WARC 复访交接演练。\n".encode("utf-8") * 3
)
ABOUT_BODY = "关于：本页与复访记录位于同一卷。\n".encode("utf-8") * 2

TARGET_BODY = b"this is the genuine body of the digest target.\n"

VOL1_NAME = "demo-vol1-revisits.warc"
VOL2_NAME = "demo-vol2-originals.warc"
VOL3_NAME = "demo-vol3-broken.warc"

# What each one-click demo loads.
DEMO_SETS: Dict[str, List[str]] = {
    "good": [VOL1_NAME, VOL2_NAME],
    "missing": [VOL1_NAME],
    "originals": [VOL2_NAME],
    "broken": [VOL3_NAME],
}

DEMO_LABELS = {
    "good": "完整两卷（跨卷引用 + 复访链 + 同卷引用）",
    "missing": "缺卷演练：先只传复访卷",
    "originals": "补齐缺卷：载入原卷并按原选择重试",
    "broken": "异常样例：缺引用 / 成环 / 摘要不符 / 分块 / 压缩",
}

# The pre-checked selection for the guided demos.
DEMO_SELECTION: Dict[str, List[str]] = {
    "missing": [REV_HOME, REV_HOME_LATER, REV_NEWS, REV_ABOUT],
    "good": [REV_HOME, REV_HOME_LATER, REV_NEWS, REV_ABOUT],
    "broken": [BAD_MISSING, CYCLE_A, CYCLE_B, BAD_DIGEST, BAD_CHUNKED, BAD_GZIP],
}


def sha1_b32(body: bytes) -> str:
    return bytes_to_base32_sha1(hashlib.sha1(body).digest())


def _http_headers(
    status: str,
    content_type: str,
    body_len: Optional[int],
    extra: Optional[List[tuple]] = None,
) -> StatusAndHeaders:
    headers: List[tuple] = [("Content-Type", content_type)]
    if body_len is not None:
        headers.append(("Content-Length", str(body_len)))
    headers.extend(extra or [])
    return StatusAndHeaders(status, headers, protocol="HTTP/1.1")


def _write_response(
    writer: WARCWriter,
    *,
    record_id: str,
    uri: str,
    date: str,
    body: bytes,
    content_type: str = "text/html; charset=utf-8",
    extra_http: Optional[List[tuple]] = None,
) -> None:
    http_headers = _http_headers(
        "200 OK",
        content_type,
        len(body),
        [("X-Demo-Volume", "original")] + (extra_http or []),
    )
    warc_headers = {
        "WARC-Type": "response",
        "WARC-Record-ID": record_id,
        "WARC-Date": date,
        "WARC-Target-URI": uri,
    }
    record = writer.create_warc_record(
        uri,
        "response",
        payload=io.BytesIO(body),
        length=len(body),
        http_headers=http_headers,
        warc_headers_dict=warc_headers,
    )
    writer.write_record(record)


def _write_revisit(
    writer: WARCWriter,
    *,
    record_id: str,
    uri: str,
    date: str,
    refers_to: str,
    body: bytes,
    label: str,
    digest_override: Optional[str] = None,
    chunked: bool = False,
    content_encoding: Optional[str] = None,
) -> None:
    extra = [
        ("X-Demo-Volume", "revisit"),
        ("X-Revisit-Label", label),
    ]
    if chunked:
        # Deliberately no Content-Length; chunked framing marker instead.
        extra.append(("Transfer-Encoding", "chunked"))
        http_headers = StatusAndHeaders(
            "200 OK",
            [
                ("Content-Type", "text/plain; charset=utf-8"),
                ("Transfer-Encoding", "chunked"),
                ("X-Demo-Volume", "revisit"),
                ("X-Revisit-Label", label),
            ],
            protocol="HTTP/1.1",
        )
    elif content_encoding:
        http_headers = _http_headers(
            "200 OK",
            "text/plain; charset=utf-8",
            len(body),
            [("Content-Encoding", content_encoding)] + extra,
        )
    else:
        http_headers = _http_headers(
            "200 OK",
            "text/html; charset=utf-8",
            len(body),
            extra,
        )

    warc_headers = {
        "WARC-Type": "revisit",
        "WARC-Record-ID": record_id,
        "WARC-Date": date,
        "WARC-Target-URI": uri,
        "WARC-Profile": IPD_PROFILE_1_1,
        "WARC-Refers-To": refers_to,
        "WARC-Payload-Digest": digest_override or sha1_b32(body),
    }
    record = writer.create_warc_record(
        uri,
        "revisit",
        payload=io.BytesIO(b""),
        length=0,
        http_headers=http_headers,
        warc_headers_dict=warc_headers,
    )
    writer.write_record(record)


def build_vol1(path: str) -> None:
    with open(path, "wb") as out:
        w = WARCWriter(out, gzip=False, warc_version="1.1")

        _write_revisit(
            w,
            record_id=REV_HOME,
            uri="http://demo.archive.test/home",
            date="2026-03-01T09:00:00Z",
            refers_to=ORIG_HOME,
            body=HOME_BODY,
            label="home-first-revisit",
        )
        _write_revisit(
            w,
            record_id=REV_HOME_LATER,
            uri="http://demo.archive.test/home",
            date="2026-05-01T09:30:00Z",
            refers_to=REV_HOME,  # revisit -> revisit chain
            body=HOME_BODY,
            label="home-second-revisit-via-revisit",
        )
        _write_revisit(
            w,
            record_id=REV_NEWS,
            uri="http://demo.archive.test/news",
            date="2026-03-02T10:15:00Z",
            refers_to=ORIG_NEWS,  # cross volume
            body=NEWS_BODY,
            label="news-cross-volume",
        )
        _write_revisit(
            w,
            record_id=REV_ABOUT,
            uri="http://demo.archive.test/about",
            date="2026-03-03T11:45:00Z",
            refers_to=ORIG_ABOUT,  # same volume
            body=ABOUT_BODY,
            label="about-same-volume",
        )
        _write_response(
            w,
            record_id=ORIG_ABOUT,
            uri="http://demo.archive.test/about",
            date="2026-02-20T08:00:00Z",
            body=ABOUT_BODY,
            content_type="text/plain; charset=utf-8",
        )


def build_vol2(path: str) -> None:
    with open(path, "wb") as out:
        w = WARCWriter(out, gzip=False, warc_version="1.1")
        _write_response(
            w,
            record_id=ORIG_HOME,
            uri="http://demo.archive.test/home",
            date="2026-01-10T12:00:00Z",
            body=HOME_BODY,
        )
        _write_response(
            w,
            record_id=ORIG_NEWS,
            uri="http://demo.archive.test/news",
            date="2026-01-11T12:00:00Z",
            body=NEWS_BODY,
            content_type="text/plain; charset=utf-8",
        )


def build_vol3(path: str) -> None:
    with open(path, "wb") as out:
        w = WARCWriter(out, gzip=False, warc_version="1.1")

        # Genuine target body, but BAD_DIGEST declares the wrong digest.
        _write_response(
            w,
            record_id=BODY_GOOD,
            uri="http://demo.archive.test/digest-target",
            date="2026-01-12T08:00:00Z",
            body=TARGET_BODY,
            content_type="text/plain; charset=utf-8",
        )
        wrong = sha1_b32(b"some completely different payload bytes")
        _write_revisit(
            w,
            record_id=BAD_DIGEST,
            uri="http://demo.archive.test/bad-digest",
            date="2026-03-10T08:00:00Z",
            refers_to=BODY_GOOD,
            body=TARGET_BODY,
            label="declared-digest-is-wrong",
            digest_override=wrong,
        )

        # Dangling reference (simulates a missing original volume).
        _write_revisit(
            w,
            record_id=BAD_MISSING,
            uri="http://demo.archive.test/missing",
            date="2026-03-11T08:00:00Z",
            refers_to=MISSING_TARGET,
            body=b"",
            label="refers-to-a-record-not-uploaded",
            digest_override=sha1_b32(b"missing body placeholder"),
        )

        # Two-node cycle.
        _write_revisit(
            w,
            record_id=CYCLE_A,
            uri="http://demo.archive.test/cycle-a",
            date="2026-03-12T08:00:00Z",
            refers_to=CYCLE_B,
            body=b"cycle-a",
            label="cycle-node-a",
        )
        _write_revisit(
            w,
            record_id=CYCLE_B,
            uri="http://demo.archive.test/cycle-b",
            date="2026-03-12T08:01:00Z",
            refers_to=CYCLE_A,
            body=b"cycle-b",
            label="cycle-node-b",
        )

        # Chunked source + chunked revisit: must be refused as unsupported.
        chunked_body = b"5\r\nHello\r\n8\r\n chunked\r\n0\r\n\r\n"
        chunked_headers = StatusAndHeaders(
            "200 OK",
            [
                ("Content-Type", "text/plain"),
                ("Transfer-Encoding", "chunked"),
                ("X-Demo-Volume", "original"),
            ],
            protocol="HTTP/1.1",
        )
        wh = {
            "WARC-Type": "response",
            "WARC-Record-ID": CHUNKED_SRC,
            "WARC-Date": "2026-01-13T08:00:00Z",
            "WARC-Target-URI": "http://demo.archive.test/chunked",
        }
        rec = w.create_warc_record(
            "http://demo.archive.test/chunked",
            "response",
            payload=io.BytesIO(chunked_body),
            length=len(chunked_body),
            http_headers=chunked_headers,
            warc_headers_dict=wh,
        )
        w.write_record(rec)
        _write_revisit(
            w,
            record_id=BAD_CHUNKED,
            uri="http://demo.archive.test/chunked",
            date="2026-03-13T08:00:00Z",
            refers_to=CHUNKED_SRC,
            body=b"",
            label="chunked-not-supported",
            digest_override=sha1_b32(b"Hello chunked"),
            chunked=True,
        )

        # Content-encoded (gzip) source + revisit: also unsupported.
        raw = b"compressed payload " * 20
        gz = gzip.compress(raw)
        _write_response(
            w,
            record_id=GZIP_SRC,
            uri="http://demo.archive.test/gzip",
            date="2026-01-14T08:00:00Z",
            body=gz,
            content_type="text/plain",
            extra_http=[("Content-Encoding", "gzip")],
        )
        _write_revisit(
            w,
            record_id=BAD_GZIP,
            uri="http://demo.archive.test/gzip",
            date="2026-03-14T08:00:00Z",
            refers_to=GZIP_SRC,
            body=raw,
            label="gzip-not-supported",
            content_encoding="gzip",
        )


BUILDERS = {
    VOL1_NAME: build_vol1,
    VOL2_NAME: build_vol2,
    VOL3_NAME: build_vol3,
}


def generate_file(name: str, path: str) -> str:
    BUILDERS[name](path)
    return path


def generate_all(target_dir: str) -> Dict[str, str]:
    os.makedirs(target_dir, exist_ok=True)
    paths: Dict[str, str] = {}
    for name, builder in BUILDERS.items():
        path = os.path.join(target_dir, name)
        builder(path)
        paths[name] = path
    return paths


def load_demo_set(store: "object", set_name: str) -> List[Dict[str, object]]:
    """Generate a demo set in a temp dir and import it into a session store."""
    if set_name not in DEMO_SETS:
        raise ValueError(f"unknown demo set: {set_name}")
    imported: List[Dict[str, object]] = []
    tmpdir = tempfile.mkdtemp(prefix="warc-demo-")
    try:
        for name in DEMO_SETS[set_name]:
            path = os.path.join(tmpdir, name)
            generate_file(name, path)
            imported.append(store.import_volume_path(path, name))  # type: ignore[attr-defined]
    finally:
        # Imported files are hardlinked/copied into the session; safe to drop.
        for root, _dirs, files in os.walk(tmpdir):
            for f in files:
                try:
                    os.remove(os.path.join(root, f))
                except OSError:
                    pass
        try:
            os.rmdir(tmpdir)
        except OSError:
            pass
    return imported
