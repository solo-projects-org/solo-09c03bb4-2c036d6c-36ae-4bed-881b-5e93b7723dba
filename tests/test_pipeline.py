"""End-to-end core + Flask tests for the WARC revisit hand-over service."""

from __future__ import annotations

import hashlib
import io
import os
import threading
import time

import pytest
from warcio.archiveiterator import ArchiveIterator
from warcio.statusandheaders import StatusAndHeaders
from warcio.warcwriter import WARCWriter

from app.core import (
    CoreError,
    SessionStore,
    add_bad_region,
    build_package,
    list_bad_regions,
    read_record_extent,
    remove_bad_region,
)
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
    ORIG_HOME,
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


# --------------------------------------------------------------------------- #
# bad-region registry
# --------------------------------------------------------------------------- #


def record_ranges(store, key):
    """Return the header/block byte ranges for a record in the session."""
    index = store.load_index()
    entry = index["records"][normalize_record_id(key)]
    loc = entry["locations"][0]
    volume = next(v for v in index["volumes"] if v["id"] == loc["volume_id"])
    return loc["offset"], entry["header_len"], entry["block_len"], volume


def test_bad_region_registration_validates_and_persists(paths):
    store = make_store(paths, "damagesession01")
    vol = store.import_volume_path(paths["samples"]["demo-vol1-revisits.warc"])

    with pytest.raises(CoreError):
        add_bad_region(store, vol["id"], -1, 10)
    with pytest.raises(CoreError):
        add_bad_region(store, vol["id"], 10, 10)  # empty [10, 10)
    with pytest.raises(CoreError):
        add_bad_region(store, vol["id"], 20, 10)  # inverted
    with pytest.raises(CoreError):
        add_bad_region(store, vol["id"], 0, vol["size"] + 1)  # beyond the file
    with pytest.raises(CoreError):
        add_bad_region(store, "vdoesnotexist", 0, 4)

    region = add_bad_region(store, vol["id"], 600, 620, "登记单 B-17")
    assert region["start"] == 600 and region["end"] == 620
    assert region["volume_name"] == "demo-vol1-revisits.warc"

    # Re-opening the store (a process restart) must still see the region.
    reopened = SessionStore(paths["data"], "damagesession01")
    regions = list_bad_regions(reopened)
    assert len(regions) == 1
    assert regions[0]["start"] == 600 and regions[0]["end"] == 620
    assert regions[0]["note"] == "登记单 B-17"

    # Identical re-registration is idempotent; removal is persisted too.
    add_bad_region(reopened, vol["id"], 600, 620, "登记单 B-17")
    assert len(list_bad_regions(reopened)) == 1
    assert remove_bad_region(reopened, region["id"]) is True
    assert list_bad_regions(SessionStore(paths["data"], "damagesession01")) == []


def test_bad_region_in_warc_header_refuses_package(paths):
    store = make_store(paths, "damagesession02")
    load_good_volumes(store, paths)
    offset, header_len, block_len, volume = record_ranges(store, REV_HOME)

    # A region wholly inside REV_HOME's WARC header intersects the header.
    region = add_bad_region(store, volume["id"], offset + 5, offset + 15)
    report = build_package(store, [REV_HOME, REV_NEWS])
    assert report["ok"] is False
    assert report["damaged"] is True
    assert store.current_result() is None

    hits = report["damage_hits"]
    assert len(hits) == 1
    hit = hits[0]
    assert hit["record_id"] == REV_HOME
    assert hit["part"] == "header"
    assert hit["region_id"] == region["id"]
    assert hit["volume_name"] == "demo-vol1-revisits.warc"
    assert hit["part_range"] == [offset, offset + header_len]

    assert [a["record_id"] for a in report["affected_revisits"]] == [REV_HOME]
    errors = [e for e in report["errors"] if e["code"] == "damaged-region"]
    assert len(errors) == 1
    assert errors[0]["record_id"] == REV_HOME
    assert errors[0]["volume_id"] == volume["id"]
    assert errors[0]["region_start"] == offset + 5
    assert errors[0]["region_end"] == offset + 15

    # The unrelated selected revisit stays unaffected in the chain display.
    details = report["damage_chains"]
    assert len(details) == 1 and details[0]["root_key"] == normalize_record_id(REV_HOME)


def test_bad_region_in_data_block_and_exclusive_end(paths):
    store = make_store(paths, "damagesession03")
    load_good_volumes(store, paths)
    offset, header_len, block_len, volume = record_ranges(store, REV_HOME)
    block_start = offset + header_len
    block_end = block_start + block_len

    # [end, end+1) starts exactly at the block end -> no intersection.
    add_bad_region(store, volume["id"], block_end, block_end + 10)
    report = build_package(store, [REV_HOME])
    assert report["ok"] is True, report["errors"]

    # [block_end - 10, block_end) still touches the last byte of the block.
    add_bad_region(store, volume["id"], block_end - 10, block_end)
    report = build_package(store, [REV_HOME])
    assert report["ok"] is False
    hit = report["damage_hits"][0]
    assert hit["part"] == "block"
    assert hit["part_range"] == [block_start, block_end]


def test_bad_region_only_blocks_chains_that_use_it(paths):
    store = make_store(paths, "damagesession04")
    load_good_volumes(store, paths)
    home_offset, _, _, volume = record_ranges(store, REV_HOME)
    add_bad_region(store, volume["id"], home_offset, home_offset + 4)

    # Selection that never consults the damaged record: builds normally.
    unrelated = build_package(store, [REV_NEWS, REV_ABOUT])
    assert unrelated["ok"] is True, unrelated["errors"]
    assert unrelated["damaged"] is False

    # Adding the damaged revisit blocks the package, naming only it.
    report = build_package(store, [REV_NEWS, REV_HOME])
    assert report["ok"] is False
    assert report["damaged"] is True
    assert {a["record_id"] for a in report["affected_revisits"]} == {REV_HOME}
    named = {e.get("record_id") for e in report["errors"] if e["code"] == "damaged-region"}
    assert named == {REV_HOME}


def test_damaged_chain_is_reported_with_volume_and_offsets(paths):
    store = make_store(paths, "damagesession05")
    load_good_volumes(store, paths)
    _, _, _, volume = record_ranges(store, REV_HOME)
    add_bad_region(store, volume["id"], 600, 620)

    report = build_package(store, [REV_HOME_LATER])
    assert report["ok"] is False
    chain = report["damage_chains"][0]["chain"]
    assert [row["record_key"] for row in chain] == [
        normalize_record_id(REV_HOME_LATER),
        normalize_record_id(REV_HOME),
        normalize_record_id(ORIG_HOME),
    ]
    # The chain is traced through the actual copies used, one per volume.
    assert chain[0]["volume_name"] == "demo-vol1-revisits.warc"
    assert chain[2]["volume_name"] == "demo-vol2-originals.warc"
    assert chain[1]["hit_parts"], chain[1]
    assert "坏区" in chain[1]["hit_parts"][0]


def test_healthy_duplicate_copy_is_used_despite_damage_elsewhere(paths, tmp_path):
    body = b"duplicated original body\n" * 4
    orig = "<urn:uuid:eee00001>"
    rev = "<urn:uuid:eee00002>"
    src = tmp_path / "dup-source.warc"
    write_custom_warc(
        str(src),
        [
            {"type": "response", "id": orig, "body": body},
            {
                "type": "revisit",
                "id": rev,
                "refers_to": orig,
                "body": body,
                "digest": "sha1:" + hashlib.sha1(body).hexdigest(),
            },
        ],
    )
    store = make_store(paths, "dupsession000001")
    first = store.import_volume_path(str(src), "copy-a.warc")
    # Same file uploaded again: the record exists in two volumes.
    second = store.import_volume_path(str(src), "copy-b.warc")

    # Damage only the second copy's first record.
    index = store.load_index()
    entry = index["records"][normalize_record_id(rev)]
    assert len(entry["locations"]) == 2
    copy_b = next(l for l in entry["locations"] if l["volume_id"] == second["id"])
    add_bad_region(store, second["id"], copy_b["offset"], copy_b["offset"] + 8)
    assert list_bad_regions(store)

    # The builder reads the first copy, which is healthy -> package is fine.
    report = build_package(store, [rev])
    assert report["ok"] is True, report["errors"]
    record = read_output_records(store.current_result()["path"])[0]
    assert record["body"] == body


def test_published_package_not_withdrawn_by_late_damage(paths):
    store = make_store(paths, "publishsession01")
    load_good_volumes(store, paths)
    report = build_package(store, [REV_HOME])
    assert report["ok"] is True
    published = store.current_result()
    assert published and os.path.exists(published["path"])

    _, _, _, volume = record_ranges(store, REV_HOME)
    add_bad_region(store, volume["id"], 0, 16)
    retry = build_package(store, [REV_HOME])
    assert retry["ok"] is False and retry["damaged"] is True

    still = store.current_result()
    assert still is not None
    assert still["stored_name"] == published["stored_name"]
    assert os.path.exists(still["path"])

    # A later successful build (e.g. after removing the region) publishes a
    # new file and still leaves the old one intact.
    region = list_bad_regions(store)[0]
    remove_bad_region(store, region["id"])
    rebuilt = build_package(store, [REV_HOME])
    assert rebuilt["ok"] is True
    assert os.path.exists(published["path"])
    assert rebuilt["result"]["stored_name"] != published["stored_name"]


def test_registration_during_build_blocks_commit_but_unrelated_does_not(
    paths, monkeypatch
):
    """A registration landing mid-build is honoured at the commit point.

    The build is paused by a hook in the write phase (after the initial
    snapshot and while records are streamed) to register a bad region.  A
    region on the built chain must abort the not-yet-published package.
    """
    import app.core as core

    store = make_store(paths, "inflightsession1")
    load_good_volumes(store, paths)
    _, _, _, volume = record_ranges(store, REV_HOME)

    original = core._load_output_headers
    registered = {"done": False}

    def hook(*args, **kwargs):
        if not registered["done"]:
            registered["done"] = True
            add_bad_region(store, volume["id"], 0, 8, "生成期间登记")
        return original(*args, **kwargs)

    monkeypatch.setattr(core, "_load_output_headers", hook)
    report = build_package(store, [REV_HOME])
    assert registered["done"] is True
    assert report["ok"] is False
    assert report["damaged"] is True
    assert any(e.get("damage_phase") == "commit" for e in report["errors"])
    assert store.current_result() is None
    assert not [
        n for n in os.listdir(store.output_dir) if n.startswith(".staging")
    ]


def test_unrelated_registration_during_build_does_not_abort(paths, monkeypatch):
    import app.core as core

    store = make_store(paths, "inflightsession2")
    load_good_volumes(store, paths)
    other_offset, _, _, other_volume = record_ranges(store, REV_NEWS)

    original = core._load_output_headers
    registered = {"done": False}

    def hook(*args, **kwargs):
        if not registered["done"]:
            registered["done"] = True
            # Damages REV_NEWS's header; the built package only uses REV_HOME.
            add_bad_region(store, other_volume["id"], other_offset, other_offset + 8)
        return original(*args, **kwargs)

    monkeypatch.setattr(core, "_load_output_headers", hook)
    report = build_package(store, [REV_HOME])
    assert registered["done"] is True
    assert report["ok"] is True, report["errors"]
    assert report["damaged"] is False
    assert store.current_result() is not None


def test_registration_is_not_blocked_by_a_running_build(paths):
    """The damage lock is independent from the long-held session lock."""
    store = make_store(paths, "lockchecksession")
    store.import_volume_path(paths["samples"]["demo-vol1-revisits.warc"])
    index = store.load_index()
    volume = index["volumes"][0]

    started = threading.Event()
    release = threading.Event()
    result = {}

    def hold_session_lock():
        with store.lock():
            started.set()
            release.wait(10)

    worker = threading.Thread(target=hold_session_lock)
    worker.start()
    try:
        assert started.wait(5)
        t0 = time.time()
        region = add_bad_region(store, volume["id"], 100, 120, "并发生成期间")
        elapsed = time.time() - t0
        result["ok"] = True
        assert region["id"]
        assert elapsed < 2.0, f"registration waited {elapsed:.1f}s for the build lock"
    finally:
        release.set()
        worker.join(10)


def test_lazy_extent_lookup_for_old_index_without_rescan(paths):
    """Sessions indexed by an earlier version get extents from one header read."""
    store = make_store(paths, "legacyindex0001")
    volume = store.import_volume_path(paths["samples"]["demo-vol1-revisits.warc"])
    index = store.load_index()
    for entry in index["records"].values():
        entry.pop("header_len", None)
        entry.pop("block_len", None)
        for loc in entry.get("locations") or []:
            loc.pop("header_len", None)
            loc.pop("block_len", None)
    store.save_index(index)

    path = store.volume_path(volume)
    header_len, block_len = read_record_extent(path, 0)
    assert header_len == 512 and block_len == 141

    add_bad_region(store, volume["id"], 0, 8)
    store.import_volume_path(paths["samples"]["demo-vol2-originals.warc"])
    report = build_package(store, [REV_HOME])
    assert report["ok"] is False
    hit = report["damage_hits"][0]
    assert hit["record_key"] == normalize_record_id(REV_HOME)
    assert hit["part"] == "header"
    # The lazily learned extents were persisted into the existing index.
    refreshed = store.load_index()
    assert refreshed["records"][normalize_record_id(REV_HOME)]["header_len"] == 512


def test_damage_json_api(client, paths):
    sid = client.post("/api/sessions").get_json()["sid"]
    with open(paths["samples"]["demo-vol1-revisits.warc"], "rb") as fh:
        client.post(
            f"/api/sessions/{sid}/volumes",
            data={"files": [(fh, "demo-vol1-revisits.warc")]},
            content_type="multipart/form-data",
        )
    state = client.get(f"/api/sessions/{sid}").get_json()
    volume = state["volumes"][0]

    bad = client.post(
        f"/api/sessions/{sid}/damage",
        json={"volume_id": volume["id"], "start": -3, "end": 10},
    )
    assert bad.status_code == 400 and bad.get_json()["ok"] is False
    bad = client.post(
        f"/api/sessions/{sid}/damage", json={"volume_id": "nope", "start": 0, "end": 4}
    )
    assert bad.status_code == 400

    resp = client.post(
        f"/api/sessions/{sid}/damage",
        json={"volume_id": volume["id"], "start": 512, "end": 520, "note": "api"},
    )
    assert resp.status_code == 201
    region = resp.get_json()["region"]
    listed = client.get(f"/api/sessions/{sid}/damage").get_json()["regions"]
    assert [r["id"] for r in listed] == [region["id"]]

    page = client.get(f"/s/{sid}")
    assert page.status_code == 200
    assert "卷内坏区登记".encode() in page.data

    resp = client.delete(f"/api/sessions/{sid}/damage/{region['id']}")
    assert resp.status_code == 200
    assert client.get(f"/api/sessions/{sid}/damage").get_json()["regions"] == []
    assert client.delete(f"/api/sessions/{sid}/damage/{region['id']}").status_code == 404


def test_damage_demo_page_shows_hits(client):
    sid = client.post("/api/sessions").get_json()["sid"]
    resp = client.post(f"/s/{sid}/demo/damage", follow_redirects=True)
    assert resp.status_code == 200
    text = resp.data.decode("utf-8")
    assert "整包未生成" in text
    assert "受坏区影响的所选复访" in text
    assert "命中的记录 / 卷 / 坏区" in text
    assert "整条复访引用链核对" in text
    assert "damaged-region" in text
    assert "22222222-0000-4000-8000-000000000001" in text
    assert "demo-vol1-revisits.warc" in text
    # The bad region row is rendered in the registry table.
    assert "演示：复访卷内一段模拟坏区" in text
