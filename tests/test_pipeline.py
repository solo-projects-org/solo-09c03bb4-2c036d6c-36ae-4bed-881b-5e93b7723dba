"""End-to-end core + Flask tests for the WARC revisit hand-over service."""

from __future__ import annotations

import hashlib
import io
import os

import pytest
from warcio.archiveiterator import ArchiveIterator
from warcio.statusandheaders import StatusAndHeaders
from warcio.warcwriter import WARCWriter

from app.core import SessionStore, build_package
from app.digestutil import normalize_record_id
from app.sample_data import (
    BAD_CHUNKED,
    BAD_DIGEST,
    BAD_GZIP,
    BAD_MISSING,
    CYCLE_A,
    CYCLE_B,
    DEMO_SELECTION,
    HOME_BODY,
    NEWS_BODY,
    ABOUT_BODY,
    REV_ABOUT,
    REV_HOME,
    REV_HOME_LATER,
    REV_NEWS,
    generate_all,
)
from app.server import create_app


# --------------------------------------------------------------------------- #
# fixtures / helpers
# --------------------------------------------------------------------------- #


@pytest.fixture()
def paths(tmp_path):
    sample_dir = tmp_path / "samples"
    generated = generate_all(str(sample_dir))
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    return {"samples": generated, "data": str(data_dir)}


def make_store(paths, sid="testsession0001"):
    return SessionStore(paths["data"], sid)


def load_good_volumes(store, paths):
    store.import_volume_path(paths["samples"]["demo-vol1-revisits.warc"])
    store.import_volume_path(paths["samples"]["demo-vol2-originals.warc"])


def read_output_records(path):
    """Return records with bodies, reading inside the iteration."""
    out = []
    with open(path, "rb") as fh:
        assert fh.read(8) == b"WARC/1.1"
        fh.seek(0)
        for record in ArchiveIterator(fh):
            body = record.content_stream().read()
            out.append(
                {
                    "type": record.rec_type,
                    "id": record.rec_headers.get_header("WARC-Record-ID"),
                    "date": record.rec_headers.get_header("WARC-Date"),
                    "uri": record.rec_headers.get_header("WARC-Target-URI"),
                    "digest": record.rec_headers.get_header("WARC-Payload-Digest"),
                    "status": record.http_headers.get_statuscode()
                    if record.http_headers
                    else None,
                    "headers": list(record.http_headers.headers)
                    if record.http_headers
                    else [],
                    "body": body,
                }
            )
    return out


def write_custom_warc(path, records_spec):
    """records_spec: list of dicts describing response/revisit records."""
    with open(path, "wb") as out:
        w = WARCWriter(out, gzip=False, warc_version="1.1")
        for spec in records_spec:
            body = spec.get("body", b"")
            if spec["type"] == "response":
                hh = StatusAndHeaders(
                    spec.get("status", "200 OK"),
                    spec.get(
                        "headers",
                        [
                            ("Content-Type", "text/plain"),
                            ("Content-Length", str(len(body))),
                        ],
                    ),
                    protocol="HTTP/1.1",
                )
                wh = {
                    "WARC-Type": "response",
                    "WARC-Record-ID": spec["id"],
                    "WARC-Date": spec.get("date", "2026-01-01T00:00:00Z"),
                    "WARC-Target-URI": spec.get("uri", "http://x.test/a"),
                }
                rec = w.create_warc_record(
                    spec.get("uri", "http://x.test/a"),
                    "response",
                    payload=io.BytesIO(body),
                    length=len(body),
                    http_headers=hh,
                    warc_headers_dict=wh,
                )
                w.write_record(rec)
            else:
                hh = StatusAndHeaders(
                    spec.get("status", "200 OK"),
                    spec.get(
                        "headers",
                        [
                            ("Content-Type", "text/plain"),
                            ("Content-Length", str(len(body))),
                        ],
                    ),
                    protocol="HTTP/1.1",
                )
                wh = {
                    "WARC-Type": "revisit",
                    "WARC-Record-ID": spec["id"],
                    "WARC-Date": spec.get("date", "2026-02-01T00:00:00Z"),
                    "WARC-Target-URI": spec.get("uri", "http://x.test/a"),
                    "WARC-Profile": spec.get(
                        "profile",
                        "http://netpreserve.org/warc/1.1/revisit/"
                        "identical-payload-digest",
                    ),
                    "WARC-Refers-To": spec["refers_to"],
                    "WARC-Payload-Digest": spec["digest"],
                }
                rec = w.create_warc_record(
                    spec.get("uri", "http://x.test/a"),
                    "revisit",
                    payload=io.BytesIO(b""),
                    length=0,
                    http_headers=hh,
                    warc_headers_dict=wh,
                )
                w.write_record(rec)


# --------------------------------------------------------------------------- #
# scanning
# --------------------------------------------------------------------------- #


def test_scan_indexes_ipd_revisits_and_flags(paths):
    store = make_store(paths)
    vol = store.import_volume_path(paths["samples"]["demo-vol1-revisits.warc"])
    assert vol["record_count"] == 5
    assert vol["error"] is None
    index = store.load_index()
    assert len(index["records"]) == 5
    selectable = [r for r in index["records"].values() if r["selectable"]]
    assert len(selectable) == 4
    for row in selectable:
        assert row["ipd"] is True
        assert row["http"]["status_code"] == 200
        assert row["http"]["supported"] is True


def test_gzip_warc_is_rejected_with_clear_message(paths, tmp_path):
    import gzip

    gz_path = tmp_path / "big.warc.gz"
    with open(paths["samples"]["demo-vol1-revisits.warc"], "rb") as src:
        with gzip.open(gz_path, "wb") as dst:
            dst.write(src.read())
    store = make_store(paths)
    vol = store.import_volume_path(str(gz_path), "big.warc.gz")
    assert vol["error"]
    assert "gzip" in vol["error"] or "未压缩" in vol["error"]


# --------------------------------------------------------------------------- #
# happy-path restoration
# --------------------------------------------------------------------------- #


def test_restore_all_chains_preserves_fields_and_bodies(paths):
    store = make_store(paths)
    load_good_volumes(store, paths)

    selection = [REV_HOME_LATER, REV_NEWS, REV_ABOUT, REV_HOME]
    report = build_package(store, selection)
    assert report["ok"], report["errors"]
    assert report["result"]["record_count"] == 4

    result = store.current_result()
    assert result and os.path.exists(result["path"])
    records = read_output_records(result["path"])
    assert len(records) == 4

    by_id = {normalize_record_id(r["id"]): r for r in records}
    expected = {
        normalize_record_id(REV_HOME): HOME_BODY,
        normalize_record_id(REV_HOME_LATER): HOME_BODY,
        normalize_record_id(REV_NEWS): NEWS_BODY,
        normalize_record_id(REV_ABOUT): ABOUT_BODY,
    }
    assert set(by_id) == set(expected)

    # order follows the submitted selection
    assert [normalize_record_id(r["id"]) for r in records] == [
        normalize_record_id(x) for x in selection
    ]

    for key, body in expected.items():
        rec = by_id[key]
        assert rec["type"] == "response"
        assert rec["body"] == body
        assert hashlib.sha1(rec["body"]).hexdigest() == hashlib.sha1(body).hexdigest()
        assert rec["status"] == "200"
        header_names = [n.lower() for n, _ in rec["headers"]]
        assert "x-revisit-label" in header_names
        assert "content-length" in header_names

    # revisit identity / url / date are the ones preserved
    home_later = by_id[normalize_record_id(REV_HOME_LATER)]
    assert home_later["date"] == "2026-05-01T09:30:00Z"
    assert home_later["uri"] == "http://demo.archive.test/home"
    assert home_later["digest"].startswith("sha1:")


def test_output_contains_only_selected_records(paths):
    store = make_store(paths)
    load_good_volumes(store, paths)
    report = build_package(store, [REV_NEWS])
    assert report["ok"], report["errors"]
    records = read_output_records(store.current_result()["path"])
    assert len(records) == 1
    assert normalize_record_id(records[0]["id"]) == normalize_record_id(REV_NEWS)
    # no warcinfo record
    assert all(r["type"] == "response" for r in records)


def test_hex_digest_declaration_is_accepted_and_preserved(paths, tmp_path):
    body = b"hex declared digest body\n" * 5
    hex_digest = "sha1:" + hashlib.sha1(body).hexdigest()
    warc_path = tmp_path / "hex.warc"
    orig = "<urn:uuid:aaaa0001>"
    rev = "<urn:uuid:bbbb0001>"
    write_custom_warc(
        str(warc_path),
        [
            {"type": "response", "id": orig, "body": body},
            {
                "type": "revisit",
                "id": rev,
                "refers_to": orig,
                "digest": hex_digest,
                "body": body,
            },
        ],
    )
    store = make_store(paths, "hexsession000001")
    store.import_volume_path(str(warc_path))
    report = build_package(store, [rev])
    assert report["ok"], report["errors"]
    rec = read_output_records(store.current_result()["path"])[0]
    assert rec["body"] == body
    assert rec["digest"] == hex_digest  # exact declaration preserved


# --------------------------------------------------------------------------- #
# missing volume -> retry with original selection
# --------------------------------------------------------------------------- #


def test_missing_volume_then_complete_with_same_selection(paths):
    store = make_store(paths, "missingsession1")
    store.import_volume_path(paths["samples"]["demo-vol1-revisits.warc"])

    selection = DEMO_SELECTION["missing"]
    report = build_package(store, selection)
    assert not report["ok"]
    assert store.current_result() is None
    codes = {e["code"] for e in report["errors"]}
    assert "missing-reference" in codes
    missing = next(e for e in report["errors"] if e["code"] == "missing-reference")
    # the record carrying the dangling WARC-Refers-To is named
    assert missing["record_id"] == REV_HOME
    assert "000000000099" not in missing["record_id"]  # referrer, not target

    # selection persisted exactly
    meta = store.load_meta()
    assert set(meta["selection"]) == {normalize_record_id(x) for x in selection}

    # add the missing volume and retry using the persisted selection
    store.import_volume_path(paths["samples"]["demo-vol2-originals.warc"])
    retry_report = build_package(store, meta["selection"])
    assert retry_report["ok"], retry_report["errors"]
    assert retry_report["result"]["record_count"] == 4
    assert store.current_result() is not None


# --------------------------------------------------------------------------- #
# fault reporting
# --------------------------------------------------------------------------- #


def test_cycle_is_reported_with_all_cycle_records(paths):
    store = make_store(paths, "cyclesession0001")
    store.import_volume_path(paths["samples"]["demo-vol3-broken.warc"])
    report = build_package(store, [CYCLE_A])
    assert not report["ok"]
    cyc = [e for e in report["errors"] if e["code"] == "reference-cycle"]
    assert cyc, report["errors"]
    keys = set(cyc[0]["record_keys"])
    assert normalize_record_id(CYCLE_A) in keys
    assert normalize_record_id(CYCLE_B) in keys


def test_digest_mismatch_names_offending_record(paths):
    store = make_store(paths, "digestsession01")
    store.import_volume_path(paths["samples"]["demo-vol3-broken.warc"])
    report = build_package(store, [BAD_DIGEST])
    mm = [e for e in report["errors"] if e["code"] == "digest-mismatch"]
    assert len(mm) == 1
    assert mm[0]["record_id"] == BAD_DIGEST
    assert "actual" in mm[0] and "expected" in mm[0]
    assert store.current_result() is None


def test_chunked_and_encoded_are_refused(paths):
    store = make_store(paths, "codingsession01")
    store.import_volume_path(paths["samples"]["demo-vol3-broken.warc"])
    report = build_package(store, [BAD_CHUNKED, BAD_GZIP])
    coding = [e for e in report["errors"] if e["code"] == "unsupported-http-coding"]
    named = {e["record_id"] for e in coding}
    assert BAD_CHUNKED in named
    assert BAD_GZIP in named
    assert not report["ok"]


def test_non_ipd_revisit_refused(paths, tmp_path):
    body = b"server not modified body"
    warc_path = tmp_path / "nonipd.warc"
    orig = "<urn:uuid:cccc0001>"
    rev = "<urn:uuid:dddd0001>"
    write_custom_warc(
        str(warc_path),
        [
            {"type": "response", "id": orig, "body": body},
            {
                "type": "revisit",
                "id": rev,
                "refers_to": orig,
                "body": body,
                "digest": "sha1:" + hashlib.sha1(body).hexdigest(),
                "profile": (
                    "http://netpreserve.org/warc/1.1/revisit/server-not-modified"
                ),
            },
        ],
    )
    store = make_store(paths, "nonipdsession1")
    store.import_volume_path(str(warc_path))
    index = store.load_index()
    assert index["records"][normalize_record_id(rev)]["selectable"] is False
    report = build_package(store, [rev])
    assert any(e["code"] == "unsupported-revisit-profile" for e in report["errors"])


# --------------------------------------------------------------------------- #
# Flask HTTP layer
# --------------------------------------------------------------------------- #


@pytest.fixture()
def client(paths):
    app = create_app(base_dir=paths["data"])
    app.config["TESTING"] = True
    return app.test_client()


def test_healthz(client):
    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.get_json()["status"] == "ok"


def test_full_http_flow_and_download_guard(client, paths):
    # create session via API
    resp = client.post("/api/sessions")
    assert resp.status_code == 200
    sid = resp.get_json()["sid"]

    # nothing to download yet
    assert client.get(f"/api/sessions/{sid}/download").status_code == 404

    with open(paths["samples"]["demo-vol1-revisits.warc"], "rb") as f1, open(
        paths["samples"]["demo-vol2-originals.warc"], "rb"
    ) as f2:
        resp = client.post(
            f"/api/sessions/{sid}/volumes",
            data={
                "files": [
                    (f1, "demo-vol1-revisits.warc"),
                    (f2, "demo-vol2-originals.warc"),
                ]
            },
            content_type="multipart/form-data",
        )
    assert resp.status_code == 200, resp.data
    assert len(resp.get_json()["uploaded"]) == 2

    state = client.get(f"/api/sessions/{sid}").get_json()
    assert len(state["records"]) >= 7

    resp = client.post(
        f"/api/sessions/{sid}/build",
        json={"record_ids": [REV_HOME, REV_HOME_LATER, REV_NEWS, REV_ABOUT]},
    )
    assert resp.status_code == 200, resp.data
    body = resp.get_json()
    assert body["ok"] and body["download_url"]

    download = client.get(f"/s/{sid}/download")
    assert download.status_code == 200
    assert download.mimetype == "application/warc"
    assert download.data[:8] == b"WARC/1.1"
    # exactly four WARC records in the downloaded bytes
    tmp = paths["data"] + "/dl.warc"
    with open(tmp, "wb") as fh:
        fh.write(download.data)
    assert len(read_output_records(tmp)) == 4


def test_http_missing_then_retry_api(client, paths):
    sid = client.post("/api/sessions").get_json()["sid"]
    with open(paths["samples"]["demo-vol1-revisits.warc"], "rb") as f1:
        client.post(
            f"/api/sessions/{sid}/volumes",
            data={"files": [(f1, "vol1.warc")]},
            content_type="multipart/form-data",
        )
    resp = client.post(
        f"/api/sessions/{sid}/build",
        json={"record_ids": DEMO_SELECTION["missing"]},
    )
    assert resp.status_code == 422
    assert resp.get_json()["ok"] is False

    with open(paths["samples"]["demo-vol2-originals.warc"], "rb") as f2:
        client.post(
            f"/api/sessions/{sid}/volumes",
            data={"files": [(f2, "vol2.warc")]},
            content_type="multipart/form-data",
        )
    # retry with the server-persisted selection
    state = client.get(f"/api/sessions/{sid}").get_json()
    resp = client.post(
        f"/api/sessions/{sid}/build",
        json={"record_ids": state["selection"]},
    )
    assert resp.status_code == 200, resp.data
    assert resp.get_json()["report"]["result"]["record_count"] == 4


def test_html_page_renders_and_demo_flow(client):
    resp = client.get("/")
    assert resp.status_code == 302
    location = resp.headers["Location"]
    sid = location.rstrip("/").rsplit("/", 1)[-1]

    page = client.get(f"/s/{sid}")
    assert page.status_code == 200
    assert "WARC 复访交接台".encode() in page.data

    resp = client.post(f"/s/{sid}/demo/good", follow_redirects=True)
    assert resp.status_code == 200
    assert "整包生成成功".encode() in resp.data
    assert "下载交接 WARC".encode() in resp.data


def test_html_missing_and_broken_views_render(client):
    # missing-volume guided demo renders the error panel with record ids
    resp = client.post("/api/sessions")
    sid = resp.get_json()["sid"]

    resp = client.post(f"/s/{sid}/demo/missing", follow_redirects=True)
    assert resp.status_code == 200
    assert "整包未生成".encode() in resp.data
    assert "missing-reference".encode() in resp.data
    assert "按原选择重试".encode() in resp.data

    # completing with the originals demo rebuilds using the saved selection
    resp = client.post(f"/s/{sid}/demo/originals", follow_redirects=True)
    assert resp.status_code == 200
    assert "整包生成成功".encode() in resp.data

    # broken demo renders cycle / mismatch / coding errors
    sid2 = client.post("/api/sessions").get_json()["sid"]
    resp = client.post(f"/s/{sid2}/demo/broken", follow_redirects=True)
    assert resp.status_code == 200
    text = resp.data.decode("utf-8")
    assert "reference-cycle" in text
    assert "digest-mismatch" in text
    assert "unsupported-http-coding" in text
    assert "44444444-0000-4000-8000-000000000003" in text  # cycle record id
