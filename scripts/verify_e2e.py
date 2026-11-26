#!/usr/bin/env python3
"""Trial-run the real service under gunicorn.

What it verifies
----------------
1. The web home page renders.
2. Missing-volume flow over real HTTP: upload revisit volume only -> build
   fails naming the dangling record; add the original volume -> retry with
   the persisted selection -> success -> download a valid 4-record WARC.
3. A single 300 MiB body behind a revisit -> revisit -> response chain is
   restored, with SHA-1 matching every revisit declaration, while sampling
   the gunicorn processes' RSS to prove the 256 MiB memory cap is safe.

Usage::

    .venv/bin/python scripts/verify_e2e.py [--size-mib 300] [--skip-large]
"""

from __future__ import annotations

import argparse
import hashlib
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time

import requests
from warcio.archiveiterator import ArchiveIterator

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from app.digestutil import bytes_to_base32_sha1, normalize_record_id  # noqa: E402
from app.sample_data import (  # noqa: E402
    DEMO_SELECTION,
    REV_ABOUT,
    REV_HOME,
    REV_HOME_LATER,
    REV_NEWS,
    generate_all,
)

PORT = int(os.environ.get("VERIFY_PORT", "8765"))
BASE = f"http://127.0.0.1:{PORT}"

BIG_ORIG = "<urn:uuid:aaaaaaaa-0000-4000-8000-000000000001>"
BIG_MID = "<urn:uuid:bbbbbbbb-0000-4000-8000-000000000002>"
BIG_LEAF = "<urn:uuid:cccccccc-0000-4000-8000-000000000003>"


# --------------------------------------------------------------------------- #
# RSS monitor (Linux /proc)
# --------------------------------------------------------------------------- #


def _read_status(pid):
    rss = hwm = None
    ppid = None
    try:
        with open(f"/proc/{pid}/status", "r") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    rss = int(line.split()[1])  # kB
                elif line.startswith("VmHWM:"):
                    hwm = int(line.split()[1])
                elif line.startswith("PPid:"):
                    ppid = int(line.split()[1])
    except FileNotFoundError:
        return None
    return {"rss_kb": rss or 0, "hwm_kb": hwm or 0, "ppid": ppid}


def _descendants(root_pid):
    result = []
    try:
        pids = [int(p) for p in os.listdir("/proc") if p.isdigit()]
    except OSError:
        return result
    by_parent = {}
    for pid in pids:
        st = _read_status(pid)
        if st and st["ppid"] is not None:
            by_parent.setdefault(st["ppid"], []).append(pid)
    stack = [root_pid]
    seen = set()
    while stack:
        p = stack.pop()
        for child in by_parent.get(p, []):
            if child not in seen:
                seen.add(child)
                result.append(child)
                stack.append(child)
    return result


class RssMonitor(threading.Thread):
    def __init__(self, master_pid):
        super().__init__(daemon=True)
        self.master_pid = master_pid
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self.peak_sum_kb = 0
        self.peak_hwm_kb = 0

    def reset_peak(self):
        with self._lock:
            self.peak_sum_kb = 0
            self.peak_hwm_kb = 0

    def stop(self):
        self._stop.set()

    def run(self):
        while not self._stop.is_set():
            pids = [self.master_pid] + _descendants(self.master_pid)
            rss_sum = 0
            hwm_max = 0
            for pid in pids:
                st = _read_status(pid)
                if not st:
                    continue
                rss_sum += st["rss_kb"]
                hwm_max = max(hwm_max, st["hwm_kb"])
            with self._lock:
                self.peak_sum_kb = max(self.peak_sum_kb, rss_sum)
                self.peak_hwm_kb = max(self.peak_hwm_kb, hwm_max)
            time.sleep(0.08)

    def peaks_mib(self):
        with self._lock:
            return self.peak_sum_kb / 1024.0, self.peak_hwm_kb / 1024.0


# --------------------------------------------------------------------------- #
# large fixture
# --------------------------------------------------------------------------- #


def make_large_fixture(warc_path, size_mib):
    from io import BytesIO
    from warcio.statusandheaders import StatusAndHeaders
    from warcio.warcwriter import WARCWriter

    total = size_mib * 1024 * 1024
    block = (b"WARC-300MiB-verify-pattern-" * 4096)[: 1024 * 1024]  # 1 MiB
    digest = hashlib.sha1()
    body_path = warc_path + ".body"
    with open(body_path, "wb") as out:
        remaining = total
        while remaining > 0:
            chunk = block[: min(len(block), remaining)]
            out.write(chunk)
            digest.update(chunk)
            remaining -= len(chunk)
    raw_digest = digest.digest()
    digest_decl = bytes_to_base32_sha1(raw_digest)

    with open(warc_path, "wb") as out:
        w = WARCWriter(out, gzip=False, warc_version="1.1")
        hh = StatusAndHeaders(
            "200 OK",
            [
                ("Content-Type", "application/octet-stream"),
                ("Content-Length", str(total)),
                ("X-Large-Check", "three-hundred-mib"),
            ],
            protocol="HTTP/1.1",
        )
        bodyfh = open(body_path, "rb")
        try:
            rec = w.create_warc_record(
                "http://large.test/big.bin",
                "response",
                payload=bodyfh,
                length=total,
                http_headers=hh,
                warc_headers_dict={
                    "WARC-Type": "response",
                    "WARC-Record-ID": BIG_ORIG,
                    "WARC-Date": "2026-01-20T08:00:00Z",
                    "WARC-Target-URI": "http://large.test/big.bin",
                },
            )
            w.write_record(rec)
        finally:
            bodyfh.close()

        for rid, ref, label, date in [
            (BIG_MID, BIG_ORIG, "mid-revisit", "2026-02-20T08:00:00Z"),
            (BIG_LEAF, BIG_MID, "leaf-revisit", "2026-03-20T08:00:00Z"),
        ]:
            rh = StatusAndHeaders(
                "200 OK",
                [
                    ("Content-Type", "application/octet-stream"),
                    ("Content-Length", str(total)),
                    ("X-Revisit-Label", label),
                ],
                protocol="HTTP/1.1",
            )
            rrec = w.create_warc_record(
                "http://large.test/big.bin",
                "revisit",
                payload=BytesIO(b""),
                length=0,
                http_headers=rh,
                warc_headers_dict={
                    "WARC-Type": "revisit",
                    "WARC-Record-ID": rid,
                    "WARC-Date": date,
                    "WARC-Target-URI": "http://large.test/big.bin",
                    "WARC-Profile": (
                        "http://netpreserve.org/warc/1.1/revisit/"
                        "identical-payload-digest"
                    ),
                    "WARC-Refers-To": ref,
                    "WARC-Payload-Digest": digest_decl,
                },
            )
            w.write_record(rrec)

    os.remove(body_path)
    return total, raw_digest, digest_decl


# --------------------------------------------------------------------------- #
# checks
# --------------------------------------------------------------------------- #


def wait_for_server(proc):
    deadline = time.time() + 40
    last_err = None
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("gunicorn exited early")
        try:
            r = requests.get(BASE + "/healthz", timeout=2)
            if r.status_code == 200:
                return
        except requests.RequestException as exc:
            last_err = exc
            time.sleep(0.4)
    raise RuntimeError(f"server did not become ready: {last_err}")


def check_small_flow(workdir, sample_paths):
    print("\n=== 1) 还原 + 补齐缺卷（真实 HTTP） ===")
    s = requests.Session()

    home = s.get(BASE + "/", allow_redirects=True, timeout=10)
    assert home.status_code == 200
    assert "WARC 复访交接台" in home.text
    print("  home page renders:", home.url)

    sid = s.post(BASE + "/api/sessions", timeout=10).json()["sid"]
    print("  session:", sid)

    with open(sample_paths["demo-vol1-revisits.warc"], "rb") as fh:
        r = s.post(
            f"{BASE}/api/sessions/{sid}/volumes",
            files={"files": ("demo-vol1-revisits.warc", fh, "application/warc")},
            timeout=60,
        )
    assert r.status_code == 200, r.text
    print("  uploaded revisit-only volume")

    r = s.post(
        f"{BASE}/api/sessions/{sid}/build",
        json={"record_ids": DEMO_SELECTION["missing"]},
        timeout=60,
    )
    assert r.status_code == 422, r.text
    report = r.json()["report"]
    codes = {e["code"] for e in report["errors"]}
    assert "missing-reference" in codes
    referrers = {e.get("record_id") for e in report["errors"]}
    assert REV_HOME in referrers
    print("  missing volume correctly refused; named referrers:",
          sorted(x for x in referrers if x))

    # no download before success
    assert s.get(f"{BASE}/api/sessions/{sid}/download", timeout=10).status_code == 404

    with open(sample_paths["demo-vol2-originals.warc"], "rb") as fh:
        r = s.post(
            f"{BASE}/api/sessions/{sid}/volumes",
            files={"files": ("demo-vol2-originals.warc", fh, "application/warc")},
            timeout=60,
        )
    assert r.status_code == 200, r.text

    state = s.get(f"{BASE}/api/sessions/{sid}", timeout=10).json()
    r = s.post(
        f"{BASE}/api/sessions/{sid}/build",
        json={"record_ids": state["selection"]},
        timeout=60,
    )
    assert r.status_code == 200, r.text
    data = r.json()
    assert data["ok"]
    assert data["report"]["result"]["record_count"] == 4
    print("  after adding volume, retry with persisted selection -> 4 records OK")

    dl_url = data["download_url"]
    dl = s.get(dl_url if dl_url.startswith("http") else BASE + dl_url, timeout=60)
    assert dl.status_code == 200
    warc_dl = os.path.join(workdir, "small-download.warc")
    with open(warc_dl, "wb") as out:
        out.write(dl.content)

    count = 0
    ids = []
    with open(warc_dl, "rb") as fh:
        for rec in ArchiveIterator(fh):
            count += 1
            ids.append(normalize_record_id(rec.rec_headers.get_header("WARC-Record-ID")))
            _ = rec.content_stream().read()
    assert count == 4, count
    for wanted in (REV_HOME, REV_HOME_LATER, REV_NEWS, REV_ABOUT):
        assert normalize_record_id(wanted) in ids
    print("  downloaded WARC parses with exactly 4 selected response records")


def check_large_flow(workdir, size_mib, monitor):
    print(f"\n=== 2) 单条 {size_mib} MiB 正文还原 + 内存采样 ===")
    fixture = os.path.join(workdir, f"large-{size_mib}m.warc")
    total, raw_digest, digest_decl = make_large_fixture(fixture, size_mib)
    print(f"  fixture written: {os.path.getsize(fixture) / 1048576:.1f} MiB")

    s = requests.Session()
    sid = s.post(BASE + "/api/sessions", timeout=10).json()["sid"]

    monitor.reset_peak()
    t0 = time.time()
    with open(fixture, "rb") as fh:
        r = s.post(
            f"{BASE}/api/sessions/{sid}/volumes",
            files={"files": (f"large-{size_mib}m.warc", fh, "application/warc")},
            timeout=1800,
        )
    assert r.status_code == 200, r.text
    print(f"  upload+scan in {time.time() - t0:.1f}s")

    t0 = time.time()
    r = s.post(
        f"{BASE}/api/sessions/{sid}/build",
        json={"record_ids": [BIG_LEAF]},
        timeout=1800,
    )
    assert r.status_code == 200, r.text
    report = r.json()["report"]
    assert report["ok"], report["errors"]
    print(f"  build+verify in {time.time() - t0:.1f}s; "
          f"output {report['result']['size'] / 1048576:.1f} MiB")

    t0 = time.time()
    url = r.json()["download_url"]
    dl_path = os.path.join(workdir, "large-download.warc")
    h = hashlib.sha1()
    body_len = 0
    record_count = 0
    with s.get(url, stream=True, timeout=1800) as resp:
        assert resp.status_code == 200
        with open(dl_path, "wb") as out:
            for chunk in resp.iter_content(chunk_size=1 << 16):
                if chunk:
                    out.write(chunk)

    with open(dl_path, "rb") as fh:
        assert fh.read(8) == b"WARC/1.1"
        fh.seek(0)
        for rec in ArchiveIterator(fh):
            record_count += 1
            assert rec.rec_type == "response"
            assert rec.rec_headers.get_header("WARC-Record-ID") == BIG_LEAF
            assert rec.http_headers.get_header("X-Revisit-Label") == "leaf-revisit"
            stream = rec.content_stream()
            while True:
                chunk = stream.read(1 << 16)
                if not chunk:
                    break
                h.update(chunk)
                body_len += len(chunk)
    print(f"  download+verify in {time.time() - t0:.1f}s")

    assert record_count == 1
    assert body_len == total, (body_len, total)
    assert h.digest() == raw_digest, "restored body SHA-1 mismatch"
    print(f"  restored body = {body_len / 1048576:.0f} MiB, "
          f"SHA-1 matches both revisit declarations ({digest_decl[:18]}...)")

    sum_mib, hwm_mib = monitor.peaks_mib()
    print(f"  gunicorn peak summed VmRSS ~= {sum_mib:.1f} MiB, "
          f"max single-process VmHWM ~= {hwm_mib:.1f} MiB")
    assert sum_mib < 220, f"combined RSS too close to limit: {sum_mib:.1f} MiB"
    print("  MEMORY OK: comfortably below the 256 MiB service limit")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--size-mib", type=int, default=300)
    ap.add_argument("--skip-large", action="store_true")
    args = ap.parse_args()

    workdir = tempfile.mkdtemp(prefix="warc-e2e-", dir=ROOT)
    data_dir = os.path.join(workdir, "data")
    os.makedirs(data_dir, exist_ok=True)
    sample_paths = generate_all(os.path.join(workdir, "samples"))

    env = os.environ.copy()
    env["DATA_DIR"] = data_dir
    env["PYTHONPATH"] = ROOT
    env["PYTHONUNBUFFERED"] = "1"
    log_path = os.path.join(workdir, "gunicorn.log")
    logfh = open(log_path, "wb")
    proc = subprocess.Popen(
        [
            sys.executable, "-m", "gunicorn",
            "--workers", "1", "--threads", "4", "--worker-class", "gthread",
            "--bind", f"127.0.0.1:{PORT}",
            "--timeout", "1800",
            "wsgi:app",
        ],
        cwd=ROOT,
        env=env,
        stdout=logfh,
        stderr=subprocess.STDOUT,
        preexec_fn=os.setsid if os.name == "posix" else None,
    )

    monitor = RssMonitor(proc.pid)
    monitor.start()
    failures = []
    try:
        wait_for_server(proc)
        print(f"gunicorn ready on {BASE} (pid {proc.pid})")
        check_small_flow(workdir, sample_paths)
        if not args.skip_large:
            check_large_flow(workdir, args.size_mib, monitor)
    except Exception as exc:
        failures.append(exc)
        print("\nE2E FAILURE:", repr(exc))
        try:
            with open(log_path, "rb") as fh:
                tail = fh.read()[-4000:].decode("utf-8", "replace")
            print("---- gunicorn log tail ----")
            print(tail)
        except OSError:
            pass
    finally:
        monitor.stop()
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                proc.kill()
        logfh.close()

    if failures:
        print(f"\nRESULT: FAILED ({failures[0]})")
        print("workdir retained for inspection:", workdir)
        return 1
    print("\nRESULT: ALL E2E CHECKS PASSED")
    print("(temporary workdir may be removed):", workdir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
