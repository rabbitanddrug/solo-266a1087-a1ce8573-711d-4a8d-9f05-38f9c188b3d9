#!/usr/bin/env python3
"""End-to-end self-tests for the sampling-frame repository service.

Runs the real ``python -m app.server`` subprocess against a temporary volume
and exercises: validation, ordering, erase/seq semantics, snapshots, slow
streams vs compaction gate, concurrency with an independent replay oracle,
compaction size bound, and kill -9 / restart recovery with leftover files.

Usage:  python3 tests/selftest.py
"""

from __future__ import annotations

import base64
import http.client
import json
import os
import random
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def expect(cond: bool, name: str, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        FAILURES.append(f"{name} :: {detail}")
        print(f"  FAIL  {name}  {detail}")


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def http_request(port: int, method: str, path: str, body=None,
                 headers=None, raw: bytes | None = None,
                 timeout: float = 30.0):
    url = f"http://127.0.0.1:{port}{path}"
    data = None
    hdr = {}
    if raw is not None:
        data = raw
        hdr["Content-Type"] = "application/octet-stream"
    elif body is not None:
        data = json.dumps(body).encode("utf-8")
        hdr["Content-Type"] = "application/json"
    if headers:
        hdr.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdr, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers), exc.read()


def json_req(port, method, path, body=None, **kw):
    st, _h, raw = http_request(port, method, path, body=body, **kw)
    try:
        return st, json.loads(raw.decode("utf-8"))
    except Exception:
        return st, {"_raw": raw.decode("utf-8", "replace")}


def b64(payload: bytes) -> str:
    return base64.b64encode(payload).decode("ascii")


def wait_health(port: int, timeout: float = 15.0) -> bool:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            st, _, raw = http_request(port, "GET", "/healthz", timeout=2)
            if st == 200 and b"ok" in raw:
                return True
        except Exception as exc:  # connection refused while booting
            last = exc
        time.sleep(0.2)
    print(f"  (health wait failed: {last})")
    return False


class Server:
    instances: list["Server"] = []

    def __init__(self, data_dir: str | None = None, port: int | None = None,
                 log_level: str = "WARNING"):
        self.data_dir = data_dir or tempfile.mkdtemp(prefix="frtest-")
        os.makedirs(self.data_dir, exist_ok=True)
        self.port = port or free_port()
        self.proc: subprocess.Popen | None = None
        # Keep the test harness log OUT of the data volume so volume_bytes
        # measurements reflect only the repository files.
        self.log_path = os.path.join(
            tempfile.gettempdir(), f"frtest-server-{self.port}.log")
        self.log_fh = None
        self.log_level = log_level
        Server.instances.append(self)

    @classmethod
    def kill_all(cls) -> None:
        for srv in list(cls.instances):
            try:
                srv.hard_kill()
            except Exception:
                pass

    def start(self) -> None:
        self.log_fh = open(self.log_path, "ab")
        env = os.environ.copy()
        env.update({
            "DATA_DIR": self.data_dir,
            "LISTEN_PORTS": str(self.port),
            "LOG_LEVEL": self.log_level,
            "PYTHONUNBUFFERED": "1",
        })
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "app.server"],
            cwd=ROOT, env=env, stdout=self.log_fh, stderr=subprocess.STDOUT)
        if not wait_health(self.port):
            self.dump_log()
            raise RuntimeError(f"server did not become healthy on {self.port}")

    def dump_log(self, tail: int = 40) -> None:
        try:
            with open(self.log_path, "rb") as fh:
                lines = fh.read().decode("utf-8", "replace").splitlines()
            print("\n".join(lines[-tail:]))
        except OSError:
            pass

    def hard_kill(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=10)

    def terminate(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        if self.log_fh:
            self.log_fh.close()
            self.log_fh = None

    def read_log(self) -> str:
        try:
            with open(self.log_path, "rb") as fh:
                return fh.read().decode("utf-8", "replace")
        except OSError:
            return ""

    def integrity_check(self) -> str:
        db = os.path.join(self.data_dir, "frames.db")
        conn = sqlite3.connect(db, timeout=10)
        try:
            return conn.execute("PRAGMA integrity_check").fetchone()[0]
        finally:
            conn.close()


def ndjson_rows(port: int, path: str, timeout: float = 60.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        if resp.status != 200:
            return resp.status, []
        rows = []
        for line in resp:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
        return resp.status, rows
    finally:
        conn.close()


def drain_chunked_socket(f) -> int:
    """Consume a chunked response body to the terminating zero chunk."""
    total = 0
    while True:
        size_line = f.readline()
        if not size_line:
            break
        size_field = size_line.split(b";", 1)[0].strip()
        if not size_field:
            continue
        size = int(size_field, 16)
        if size == 0:
            f.readline()  # final CRLF / trailers
            break
        data = f.read(size)
        total += len(data)
        f.read(2)  # CRLF after chunk
    return total


# ---------------------------------------------------------------------------
# Phase 1: basic API + validation
# ---------------------------------------------------------------------------

def phase_basic() -> Server:
    print("\n=== Phase 1: health, catalogue, validation ===")
    srv = Server()
    srv.start()
    st, cat = json_req(srv.port, "GET", "/")
    expect(st == 200 and cat.get("service") == "sampling-frame-repository",
           "catalogue endpoint", f"status={st}")
    st, h = json_req(srv.port, "GET", "/healthz")
    expect(st == 200 and h.get("status") == "ok", "healthz")

    st, stats = json_req(srv.port, "GET", "/v1/stats")
    expect(st == 200 and stats["max_seq"] == 0
           and stats["net_payload_bytes"] == 0
           and stats["volume_bytes"] > 0,
           "initial stats", str(stats)[:200])

    # Valid batch with mixed channels, out-of-order timestamps, 1-byte and
    # 256KiB payloads.
    big = bytes((i * 37) & 0xFF for i in range(256 * 1024))
    frames = [
        {"channel": "veh-A", "ts": 2_000_000, "payload": b64(b"second")},
        {"channel": "veh-A", "ts": 1_000_000, "payload": b64(b"first")},
        {"channel": 7, "ts": 5, "payload": b64(b"x")},
        {"channel": "veh-B", "ts": 9_999_999, "payload": b64(big)},
    ]
    frames[3]["payload"] = b64(big)
    st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                         {"frames": frames})
    expect(st in (200, 201) and body.get("seq") == 1 and body.get("count") == 4,
           "valid batch -> seq 1", f"status={st} body={body}")

    # Duplicate (channel, ts) inside batch -> whole reject, no seq consumed.
    dup = {"frames": [
        {"channel": "c", "ts": 100, "payload": b64(b"a")},
        {"channel": "c", "ts": 100, "payload": b64(b"b")},
    ]}
    st, body = json_req(srv.port, "POST", "/v1/frames/batch", dup)
    expect(st == 400 and body.get("error") == "duplicate_frame_in_batch",
           "in-batch duplicate rejected", f"status={st} body={body}")
    st, stats = json_req(srv.port, "GET", "/v1/stats")
    expect(stats["max_seq"] == 1, "rejected batch consumes no seq",
           f"max_seq={stats['max_seq']}")

    # Payload too small / too large.
    st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                         {"frames": [{"channel": "c", "ts": 1,
                                      "payload": b64(b"")}]})
    expect(st == 400 and body.get("error") == "payload_out_of_range",
           "empty payload rejected", str(body)[:160])
    too_big = b"\0" * (256 * 1024 + 1)
    st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                         {"frames": [{"channel": "c", "ts": 2,
                                      "payload": b64(too_big)}]})
    expect(st == 400 and body.get("error") == "payload_out_of_range",
           "256KiB+1 payload rejected", str(body)[:160])
    # Exactly 256 KiB accepted.
    st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                         {"frames": [{"channel": "c", "ts": 3,
                                      "payload": b64(b"\xaa" * 262144)}]})
    expect(st in (200, 201) and body.get("seq") == 2, "exactly 256KiB accepted",
           f"status={st} body={body}")

    # Bad timestamp / bad JSON / unknown route.
    st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                         {"frames": [{"channel": "c", "ts": "nope",
                                      "payload": b64(b"x")}]})
    expect(st == 400, "non-integer timestamp rejected", f"{st} {body}")
    st, _, raw = http_request(srv.port, "POST", "/v1/frames/batch",
                              raw=b"{not json",
                              headers={"Content-Type": "application/json"})
    expect(st == 400, "malformed JSON rejected", f"status={st}")
    st, body = json_req(srv.port, "GET", "/no/such/route")
    expect(st == 404 and body.get("error") == "not_found", "unknown route 404")

    # Raw single-frame PUT with path channel/ts and octet body.
    st, body = json_req(srv.port, "PUT", "/v1/frames/rawch/424242",
                        raw=b"raw-binary-frame",
                        headers={"Content-Type": "application/octet-stream"})
    expect(st in (200, 201) and body.get("seq") == 3, "raw PUT single frame",
           f"status={st} body={body}")

    return srv


# ---------------------------------------------------------------------------
# Phase 2: ordering, formats, erase semantics, snapshots
# ---------------------------------------------------------------------------

def phase_semantics() -> None:
    print("\n=== Phase 2: ordering / formats / erase / snapshots ===")
    srv = Server()
    srv.start()
    try:
        # Out-of-order batch on channel "road".
        payloads = {i: f"frame-payload-{i}".encode() for i in range(6)}
        batch = [
            {"channel": "road", "ts": 3000, "payload": b64(payloads[3])},
            {"channel": "road", "ts": 1000, "payload": b64(payloads[1])},
            {"channel": "road", "ts": 2000, "payload": b64(payloads[2])},
            {"channel": "road", "ts": 4000, "payload": b64(payloads[4])},
            {"channel": "road", "ts": 5000, "payload": b64(payloads[5])},
            {"channel": "road", "ts": 1000, "payload": b64(b"DUP-KEY-LATER")},
        ]
        # NOTE: duplicate (road,1000) inside THIS batch would be rejected;
        # remove the duplicate and instead do cross-batch overlap below.
        batch = batch[:5]
        st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                            {"frames": batch})
        expect(st in (200, 201) and body["seq"] == 1, "seed batch seq=1", str(body))

        # Cross-batch overlap on (road,1000): larger seq wins.
        st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                            {"frames": [{"channel": "road", "ts": 1000,
                                         "payload": b64(b"newer-version")}]})
        expect(st in (200, 201) and body["seq"] == 2, "overlap batch seq=2",
               str(body))

        # Default JSON array read, closed interval [1000,4000], ascending.
        st, raw_h, raw = http_request(
            srv.port, "GET",
            "/v1/frames?channel=road&from=1000&to=4000")
        expect(st == 200 and raw_h.get("Content-Type", "").startswith(
            "application/json"), "default format json array",
            f"status={st} ctype={raw_h.get('Content-Type')}")
        arr = json.loads(raw)
        tss = [r["ts"] for r in arr]
        expect(tss == sorted(tss) and tss == [1000, 2000, 3000, 4000],
               "time ascending closed interval", str(tss))
        at1000 = [r for r in arr if r["ts"] == 1000]
        expect(len(at1000) == 1 and
               base64.b64decode(at1000[0]["payload_b64"]) == b"newer-version"
               and at1000[0]["seq"] == 2,
               "cross-batch overlap keeps larger seq",
               str(at1000)[:200])

        # NDJSON + alias query params (start/end, ch).
        st, rows = ndjson_rows(
            srv.port,
            "/v1/frames?ch=road&start=1000&end=5000&format=ndjson")
        expect(st == 200 and len(rows) == 5 and
               all("payload_b64" in r for r in rows),
               "ndjson stream with aliases", f"st={st} n={len(rows)}")

        # Binary framed format round-trip.
        st, _h, raw = http_request(
            srv.port, "GET",
            "/v1/frames?channel=road&from=2000&to=2000&format=binary")
        expect(st == 200 and _h.get("Content-Type") ==
               "application/x-framed-frames", "binary content type")
        off = 0
        recs = []
        while off < len(raw):
            clen = int.from_bytes(raw[off:off + 4], "little"); off += 4
            ch = raw[off:off + clen].decode(); off += clen
            ts = int.from_bytes(raw[off:off + 8], "little", signed=True); off += 8
            seq = int.from_bytes(raw[off:off + 8], "little"); off += 8
            plen = int.from_bytes(raw[off:off + 4], "little"); off += 4
            pl = raw[off:off + plen]; off += plen
            recs.append((ch, ts, seq, pl))
        expect(len(recs) == 1 and recs[0][1] == 2000 and
               recs[0][3] == payloads[2], "binary frame round-trip",
               str(recs)[:200])

        # Erase closed interval [1500, 3500] at seq 3: masks ts 2000/3000
        # (write seq 1 <= 3), but NOT ts 1000 (winner seq 2? wait: key 1000
        # winner is batch seq 2, erase seq 3 >= 2 -> masked too) and NOT
        # ts 4000/5000 outside interval.
        st, body = json_req(srv.port, "POST", "/v1/erases",
                            {"channel": "road", "from": 1500, "to": 3500})
        expect(st in (200, 201) and body["seq"] == 3, "erase seq=3", str(body))
        st, rows = ndjson_rows(
            srv.port,
            "/v1/frames?channel=road&from=0&to=9999&format=ndjson")
        visible = {r["ts"]: r for r in rows}
        expect(set(visible) == {4000, 5000, 1000},
               "erase masks closed interval incl. boundary semantics",
               f"visible ts={sorted(visible)}")
        # ts=1000 winner seq2 <= erase seq3 and inside? 1000 < 1500 -> NOT
        # in interval, so visible. Correct expectation set above includes
        # 1000. ts 2000/3000 masked.

        # Late backfill inside erased interval arrives AFTER erase (seq 4):
        # must be visible even though its ts lies in [1500,3500].
        st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                            {"frames": [{"channel": "road", "ts": 2500,
                                         "payload": b64(b"late-backfill")}]})
        expect(st in (200, 201) and body["seq"] == 4, "late backfill seq=4")
        st, rows = ndjson_rows(
            srv.port,
            "/v1/frames?channel=road&from=1500&to=3500&format=ndjson")
        got = [(r["ts"], base64.b64decode(r["payload_b64"])) for r in rows]
        expect(got == [(2500, b"late-backfill")],
               "post-erase backfill in interval stays visible", str(got))

        # Erase validation: inverted interval -> 400.
        st, body = json_req(srv.port, "POST", "/v1/erases",
                            {"channel": "road", "from": 10, "to": 1})
        expect(st == 400 and body["error"] == "invalid_interval",
               "inverted erase interval rejected")
        st, body = json_req(srv.port, "POST", "/v1/erases",
                            {"channel": "road", "to": 10})
        expect(st == 400, "erase missing from rejected")

        # ---- Snapshot pinning -----------------------------------------
        st, snap = json_req(srv.port, "POST", "/v1/snapshots")
        expect(st in (200, 201) and snap["seq"] == 4 and snap["snapshot_id"],
               "snapshot pins current seq=4", str(snap)[:200])
        sid = snap["snapshot_id"]
        # Advance head with another erase + write.
        json_req(srv.port, "POST", "/v1/erases",
                 {"channel": "road", "from": 0, "to": 99999})
        json_req(srv.port, "POST", "/v1/frames/batch",
                 {"frames": [{"channel": "road", "ts": 7777,
                              "payload": b64(b"after-snapshot")}]})
        # Snapshot at seq 4 must still show the seq-4 world (late backfill
        # at 2500 visible; the broad erase at seq5 not applied).
        st, rows = ndjson_rows(
            srv.port,
            f"/v1/snapshots/{sid}/frames?channel=road&from=0&to=9999&format=ndjson")
        snap_ts = sorted(r["ts"] for r in rows)
        expect(st == 200 and 2500 in snap_ts and 7777 not in snap_ts
               and 4000 in snap_ts,
               "snapshot is a fixed commit point", str(snap_ts))
        # Snapshot metadata + close.
        st, info = json_req(srv.port, "GET", f"/v1/snapshots/{sid}")
        expect(st == 200 and info["snapshot"]["closed"] is False,
               "snapshot info open")
        st, closed = json_req(srv.port, "DELETE",
                               f"/v1/snapshots/{sid}")
        expect(st == 200 and closed["closed"] is True, "close snapshot")
        st, body = json_req(srv.port, "GET",
                            f"/v1/snapshots/{sid}/frames?channel=road"
                            "&from=0&to=9999")
        expect(st == 410 and body.get("error") == "snapshot_closed",
               "read after close rejected with 410", f"{st} {body}")
        st, body = json_req(srv.port, "DELETE", "/v1/snapshots/nope")
        expect(st == 404, "close unknown snapshot 404")

        # Query-param erase alias works and advances seq.
        st, body = json_req(srv.port, "DELETE",
                           "/v1/frames?channel=other&from=0&to=100")
        expect(st == 200 and body["seq"] == 7,
               "DELETE query erase alias seq=7", str(body))
    finally:
        srv.terminate()


# ---------------------------------------------------------------------------
# Phase 3: slow stream vs compaction gate
# ---------------------------------------------------------------------------

def phase_slow_stream_gate() -> None:
    print("\n=== Phase 3: slow in-flight stream blocks exclusive compaction ===")
    srv = Server()
    srv.start()
    try:
        # Enough visible data to keep a stream alive while a slow client
        # reads (no erases -> every frame is visible at head).
        frames = []
        for i in range(400):
            frames.append({"channel": "slow", "ts": 1000 + i,
                           "payload": b64(bytes([i & 255]) * 4096)})
        st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                            {"frames": frames})
        expect(st in (200, 201), "seed 400x4KiB for slow stream", str(body)[:120])

        # Open a raw socket and request the STATELESS stream (no snapshot)
        # but do not drain the body while the compaction probe runs so the
        # server-side stream stays in flight (writes apply backpressure).
        sock = socket.create_connection(("127.0.0.1", srv.port), timeout=30)
        f = sock.makefile("rb")
        path = (b"/v1/frames?channel=slow&from=0&to=100000"
                b"&format=ndjson")
        sock.sendall(b"GET " + path + b" HTTP/1.1\r\nHost: x\r\n\r\n")
        status_line = f.readline()
        headers = {}
        while True:
            line = f.readline()
            if line in (b"\r\n", b"", b"\n"):
                break
            if b":" in line:
                k, v = line.split(b":", 1)
                headers[k.decode().strip().lower()] = v.decode().strip()
        expect(status_line.startswith(b"HTTP/1.1 200"),
               "slow stream headers 200", status_line[:120].decode("latin1"))
        expect(headers.get("transfer-encoding", "").lower() == "chunked",
               "slow stream uses chunked encoding", str(headers))

        # Give the server time to enter the streaming loop and block on the
        # slow client's receive window.
        time.sleep(0.8)

        # While the stream is still transferring, explicit compaction must
        # observe the active stream and NOT run the destructive cycle.
        st, compact = json_req(srv.port, "POST", "/v1/compact",
                              body={"wait": True}, timeout=15)
        gate = compact.get("gate", {})
        expect(st == 200 and compact.get("compacted") is False
               and compact.get("reason") == "gate_busy",
               "compact deferred while stream open", str(compact)[:240])
        expect(gate.get("active_streams", 0) >= 1,
               "gate reports an active stream", str(gate))

        # Now drain the chunked stream to completion so the server finishes
        # the transfer and releases the stream guard.
        drained = drain_chunked_socket(f)
        expect(drained > 1_000_000, "slow stream delivered full payload",
               f"drained={drained}")
        f.close()
        sock.close()
        time.sleep(0.5)

        # Gate is clear -> compaction runs fully and shrinks the volume.
        st, compact = json_req(srv.port, "POST", "/v1/compact",
                              body={"wait": True}, timeout=60)
        expect(st == 200 and compact.get("compacted") is True
               and compact.get("vacuumed") is True,
               "compaction completes after stream finishes",
               str(compact)[:300])
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        expect(stats["active_streams"] == 0 and stats["snapshots_open"] == 0,
               "gate counts back to zero", str({k: stats[k] for k in
               ("active_streams", "snapshots_open")}))

        # Snapshot variant: a snapshot created before an erase pins the
        # pre-erase world and a stream through it also holds the gate.
        st, snap = json_req(srv.port, "POST", "/v1/snapshots")
        sid = snap["snapshot_id"]
        expect(snap["seq"] == 1, "snapshot pins seq 1", str(snap)[:120])
        json_req(srv.port, "POST", "/v1/erases",
                 {"channel": "slow", "from": 0, "to": 10**9})
        st, rows = ndjson_rows(
            srv.port,
            f"/v1/snapshots/{sid}/frames?channel=slow&from=0&to=100000"
            "&format=ndjson", timeout=60)
        expect(st == 200 and len(rows) == 400,
               "old snapshot still reads 400 frames after later erase",
               f"st={st} n={len(rows) if isinstance(rows, list) else rows}")
        st, _ = json_req(srv.port, "DELETE", f"/v1/snapshots/{sid}")
        expect(st == 200, "snapshot closed")
        st, compact = json_req(srv.port, "POST", "/v1/compact",
                              body={"wait": True}, timeout=60)
        expect(st == 200 and compact.get("compacted") is True,
               "compaction after snapshot close", str(compact)[:200])
    finally:
        srv.terminate()


# ---------------------------------------------------------------------------
# Phase 4: concurrency + replay oracle
# ---------------------------------------------------------------------------

def phase_concurrency() -> None:
    print("\n=== Phase 4: concurrent writers/erasers/readers + oracle ===")
    srv = Server()
    srv.start()
    ops: list[dict] = []
    ops_lock = threading.Lock()
    errors: list[str] = []
    counter = iter(range(1, 10**9))
    rng = random.Random(20261209)
    channels = ["c0", "c1", "c2"]

    def record(op):
        with ops_lock:
            ops.append(op)

    def writer(wid: int, rounds: int) -> None:
        try:
            for r in range(rounds):
                oid = next(counter)
                n = rng.randint(1, 5)
                frames = []
                detail = []
                seen_keys: set[tuple[str, int]] = set()
                for i in range(n):
                    ch = channels[rng.randrange(len(channels))]
                    # Draw timestamps from a small pool to create cross-batch
                    # overlaps; ensure uniqueness WITHIN this batch (the
                    # server rejects intra-batch duplicates by spec).
                    ts = rng.choice([rng.randint(0, 25),
                                     rng.randint(0, 100000)])
                    while (ch, ts) in seen_keys:
                        ts = rng.randint(0, 100000)
                    seen_keys.add((ch, ts))
                    payload = f"w{wid}-o{oid}-f{i}".encode() * \
                        (1 + rng.randint(0, 3))
                    frames.append({"channel": ch, "ts": ts,
                                   "payload": b64(payload)})
                    detail.append((ch, ts, payload))
                st, body = json_req(srv.port, "POST",
                                    "/v1/frames/batch", {"frames": frames},
                                    timeout=30)
                if st not in (200, 201):
                    errors.append(f"writer {wid} round {r}: {st} {body}")
                    continue
                record({"kind": "write", "seq": body["seq"],
                        "frames": detail})
        except Exception as exc:  # noqa: BLE001
            errors.append(f"writer {wid} crashed: {exc!r}")

    def eraser(eid: int, rounds: int) -> None:
        try:
            for r in range(rounds):
                ch = channels[rng.randrange(len(channels))]
                t0 = rng.randint(0, 40)
                t1 = t0 + rng.randint(0, 20)
                st, body = json_req(srv.port, "POST", "/v1/erases",
                                    {"channel": ch, "from": t0, "to": t1},
                                    timeout=30)
                if st not in (200, 201):
                    errors.append(f"eraser {eid} round {r}: {st} {body}")
                    continue
                record({"kind": "erase", "seq": body["seq"],
                        "channel": ch, "t0": t0, "t1": t1})
        except Exception as exc:  # noqa: BLE001
            errors.append(f"eraser {eid} crashed: {exc!r}")

    reader_stop = threading.Event()
    reader_reads = [0]
    reader_lock = threading.Lock()

    def reader(rid: int) -> None:
        try:
            while not reader_stop.is_set():
                ch = channels[rng.randrange(len(channels))]
                st, rows = ndjson_rows(
                    srv.port,
                    f"/v1/frames?channel={ch}&from=0&to=100000"
                    "&format=ndjson", timeout=30)
                if st != 200:
                    errors.append(f"reader {rid} status {st}")
                    return
                tss = [r["ts"] for r in rows]
                if tss != sorted(tss):
                    errors.append(f"reader {rid} unsorted: {tss[:10]}")
                with reader_lock:
                    reader_reads[0] += 1
        except Exception as exc:  # noqa: BLE001
            if not reader_stop.is_set():
                errors.append(f"reader {rid} crashed: {exc!r}")

    threads = []
    for w in range(6):
        threads.append(threading.Thread(target=writer, args=(w, 25)))
    for e in range(2):
        threads.append(threading.Thread(target=eraser, args=(e, 20)))
    for r in range(3):
        threads.append(threading.Thread(target=reader, args=(r,)))
    for t in threads:
        t.start()
    # Let readers run for a while alongside the finite writers/erasers.
    for t in threads[:8]:
        t.join()
    reader_stop.set()
    for t in threads[8:]:
        t.join(timeout=30)
    time.sleep(1.0)

    expect(not errors, "no concurrency errors", "; ".join(errors[:5]))
    expect(reader_reads[0] > 20, "concurrent readers made progress",
           f"reads={reader_reads[0]}")

    n_mutations = len(ops)
    st, stats = json_req(srv.port, "GET", "/v1/stats")
    expect(stats["max_seq"] == n_mutations,
           "seq counter equals accepted mutations (no gaps/reuse)",
           f"max_seq={stats['max_seq']} ops={n_mutations}")

    # Independent replay oracle at head.
    latest: dict[tuple[str, int], tuple[int, bytes]] = {}
    erases = []
    for op in sorted(ops, key=lambda o: o["seq"]):
        if op["kind"] == "write":
            for ch, ts, payload in op["frames"]:
                latest[(ch, ts)] = (op["seq"], payload)
        else:
            erases.append(op)
    expected: dict[tuple[str, int], bytes] = {}
    for key, (wseq, payload) in latest.items():
        ch, ts = key
        masked = any(e["channel"] == ch and e["t0"] <= ts <= e["t1"]
                     and e["seq"] >= wseq for e in erases)
        if not masked:
            expected[key] = payload

    actual: dict[tuple[str, int], bytes] = {}
    for ch in channels:
        st, rows = ndjson_rows(
            srv.port,
            f"/v1/frames?channel={ch}&from=0&to=100000&format=ndjson")
        expect(st == 200, f"oracle read channel {ch}")
        for r in rows:
            actual[(r["channel"], r["ts"])] = base64.b64decode(
                r["payload_b64"])
    expect(set(actual) == set(expected),
           "oracle visible-key set matches API",
           f"missing={list(set(expected)-set(actual))[:5]} "
           f"extra={list(set(actual)-set(expected))[:5]}")
    mismatch = [k for k in expected if actual.get(k) != expected[k]]
    expect(not mismatch, "oracle payloads match (larger-seq/erase rules)",
           f"mismatches={mismatch[:3]}")

    # Force compaction under no gate and re-check the oracle (post-compaction).
    st, compact = json_req(srv.port, "POST", "/v1/compact",
                           body={"wait": True}, timeout=120)
    expect(st == 200 and compact.get("compacted"),
           "concurrent workload compacts", str(compact)[:200])
    actual2 = {}
    for ch in channels:
        _st, rows = ndjson_rows(
            srv.port,
            f"/v1/frames?channel={ch}&from=0&to=100000&format=ndjson")
        for r in rows:
            actual2[(r["channel"], r["ts"])] = base64.b64decode(
                r["payload_b64"])
    expect(actual2 == expected, "visibility unchanged after compaction")
    expect(srv.integrity_check() == "ok", "SQLite integrity_check ok")
    srv.terminate()


# ---------------------------------------------------------------------------
# Phase 5: compaction size bound
# ---------------------------------------------------------------------------

def phase_size_bound() -> None:
    print("\n=== Phase 5: compaction volume bound ===")
    srv = Server()
    srv.start()
    try:
        rng = random.Random(7)
        n_frames = 3000
        payload_size = 2048
        channels = [f"ch{i}" for i in range(8)]
        payloads = [bytes(rng.randrange(256) for _ in range(payload_size))
                    for _ in range(64)]
        # Write in shuffled-time batches of 100.
        all_keys = []
        for b in range(30):
            frames = []
            for i in range(100):
                idx = b * 100 + i
                ch = channels[idx % len(channels)]
                ts = 1_000_000 + (idx * 137) % 5_000_000
                pl = payloads[idx % len(payloads)]
                frames.append({"channel": ch, "ts": ts, "payload": b64(pl)})
                all_keys.append((ch, ts, pl))
            rng.shuffle(frames)
            st, body = json_req(srv.port, "POST",
                                "/v1/frames/batch", {"frames": frames},
                                timeout=60)
            expect(st in (200, 201), f"size workload batch {b}", str(body)[:100])

        # Erase a contiguous closed sub-range per channel (about half).
        for ci, ch in enumerate(channels):
            t0 = 1_000_000 + ci * 1000
            t1 = 3_400_000 + ci * 1000
            st, body = json_req(srv.port, "POST", "/v1/erases",
                                {"channel": ch, "from": t0, "to": t1})
            expect(st in (200, 201), f"erase {ch}", str(body)[:100])

        # Rewrite ~10% of keys with a new (larger seq) 2KiB payload.
        overlap = all_keys[::10]
        frames = [{"channel": ch, "ts": ts,
                   "payload": b64(bytes([9] * payload_size))}
                  for ch, ts, _pl in overlap]
        st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                            {"frames": frames}, timeout=60)
        expect(st in (200, 201), "overlap rewrite batch", str(body)[:100])

        st, stats = json_req(srv.port, "GET", "/v1/stats")
        print(f"  pre-compaction: volume={stats['volume_bytes']} "
              f"net={stats['net_payload_bytes']}")

        st, compact = json_req(srv.port, "POST", "/v1/compact",
                              body={"wait": True}, timeout=180)
        expect(st == 200 and compact.get("compacted") is True,
               "size-workload compaction ran", str(compact)[:200])

        # Give the background loop a beat (it should already be done).
        time.sleep(0.5)
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        net = stats["net_payload_bytes"]
        vol = stats["volume_bytes"]
        limit = int(net * 1.1 + 2 * 1024 * 1024)
        ratio = vol / max(net, 1)
        print(f"  post-compaction: volume={vol} net={net} ratio={ratio:.3f} "
              f"limit={limit} (1.1*net+2MiB)")
        expect(vol <= limit,
               "volume <= 1.1*net_payload + 2MiB",
               f"vol={vol} limit={limit} ratio={ratio:.3f}")

        # Content sanity after compaction: read everything and count against
        # an oracle computed from the same operations.
        # Recompute expected visible set from the workload definition.
        erase_ranges = [(ch, 1_000_000 + ci * 1000,
                         3_400_000 + ci * 1000)
                        for ci, ch in enumerate(channels)]
        overlap_keys = {(ch, ts) for ch, ts, _ in overlap}
        expected_count = 0
        for ch, ts, pl in all_keys:
            if (ch, ts) in overlap_keys:
                continue  # rewritten version wins
            masked = any(ech == ch and e0 <= ts <= e1
                         for ech, e0, e1 in erase_ranges)
            if not masked:
                expected_count += 1
        # Rewritten overlap frames: all have write seq after all erases?
        # Order: 30 write batches (seq1..30), 8 erases (seq31..38), overlap
        # batch seq39 -> later than every erase -> all visible.
        expected_count += len(overlap)
        actual_count = 0
        for ch in channels:
            st, rows = ndjson_rows(
                srv.port,
                f"/v1/frames?channel={ch}&from=0&to=1000000000000&format=ndjson",
                timeout=120)
            expect(st == 200, f"post-compact read {ch}")
            actual_count += len(rows)
        expect(actual_count == expected_count,
               "post-compaction visible frame count matches oracle",
               f"actual={actual_count} expected={expected_count}")
        expect(srv.integrity_check() == "ok", "integrity ok after size compact")
        srv.terminate()

        # ---- Tiny-payload stress for the overhead bound ------------------
        srv2 = Server()
        srv2.start()
        try:
            n = 20000
            frames = [{"channel": f"t{i % 4}", "ts": i,
                       "payload": b64(b"z")} for i in range(n)]
            # write in batches of 2000
            for b in range(0, n, 2000):
                st, _ = json_req(srv2.port, "POST",
                                 "/v1/frames/batch",
                                 {"frames": frames[b:b + 2000]}, timeout=60)
                expect(st in (200, 201), f"tiny batch {b}")
            for ci in range(4):
                # Erase only the low ts quarter so ~75% of the 1-byte frames
                # survive and the fixed per-row/index overhead is measured.
                json_req(srv2.port, "POST", "/v1/erases",
                         {"channel": f"t{ci}", "from": 0, "to": 4999})
            json_req(srv2.port, "POST", "/v1/compact",
                     body={"wait": True}, timeout=180)
            st, stats = json_req(srv2.port, "GET", "/v1/stats")
            net = stats["net_payload_bytes"]
            vol = stats["volume_bytes"]
            limit = int(net * 1.1 + 2 * 1024 * 1024)
            print(f"  tiny-payload: volume={vol} net={net} "
                  f"ratio={vol/max(net,1):.2f} limit={limit}")
            expect(net > 10000, "tiny-payload phase kept live frames",
                   f"net={net}")
            expect(vol <= limit,
                   "tiny-payload volume within 1.1*net+2MiB",
                   f"vol={vol} limit={limit}")
            srv2.terminate()
        finally:
            if srv2.proc and srv2.proc.poll() is None:
                srv2.terminate()
    finally:
        if srv.proc and srv.proc.poll() is None:
            srv.terminate()


# ---------------------------------------------------------------------------
# Phase 6: kill -9 / restart recovery + leftover files
# ---------------------------------------------------------------------------

def phase_crash_recovery() -> None:
    print("\n=== Phase 6: hard kills, restarts, leftover temp files ===")
    srv = Server()
    srv.start()
    rng = random.Random(99)
    acks: list[tuple[int, int, str, int]] = []  # oid, seq, channel, ts
    stop_writer = threading.Event()
    oid_box = [0]
    acks_lock = threading.Lock()

    def writer_loop(duration_hint: float):
        end = time.time() + duration_hint
        while time.time() < end and not stop_writer.is_set():
            oid_box[0] += 1
            oid = oid_box[0]
            ch = f"crash{oid % 3}"
            ts = 1_000_000 + oid
            payload = f"crash-payload-{oid}".encode() * 4
            try:
                st, body = json_req(srv.port, "POST",
                                    "/v1/frames/batch",
                                    {"frames": [{"channel": ch, "ts": ts,
                                                 "payload": b64(payload)}]},
                                    timeout=10)
                if st in (200, 201):
                    with acks_lock:
                        acks.append((oid, body["seq"], ch, ts))
            except Exception:
                pass
            time.sleep(0.01)

    def compactor_loop(duration_hint: float):
        end = time.time() + duration_hint
        while time.time() < end and not stop_writer.is_set():
            try:
                json_req(srv.port, "POST", "/v1/compact",
                         body={"wait": False}, timeout=5)
            except Exception:
                pass
            time.sleep(0.15)

    for cycle in range(3):
        acks_before = len(acks)
        wt = threading.Thread(target=writer_loop, args=(2.0,))
        ct = threading.Thread(target=compactor_loop, args=(2.0,))
        wt.start(); ct.start()
        time.sleep(1.2)  # let workload run
        srv.hard_kill()  # hard stop mid write/compaction
        stop_writer.set()
        wt.join(timeout=10); ct.join(timeout=10)
        stop_writer.clear()
        print(f"  crash cycle {cycle + 1}: acks before kill={len(acks)}")

        # Restart against the SAME volume (single + consecutive restarts).
        srv.start()
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        expect(st == 200, f"restart {cycle + 1} healthy")
        expect(srv.integrity_check() == "ok",
               f"integrity after crash cycle {cycle + 1}")
        last_ack_seq = max((a[1] for a in acks), default=0)
        expect(stats["max_seq"] >= last_ack_seq,
               f"acked seq {last_ack_seq} durable after restart",
               f"max_seq={stats['max_seq']}")

        # Every acked frame must be readable (sample all for the small set).
        missing = []
        with acks_lock:
            sample = acks[acks_before:]
        for oid, seq, ch, ts in sample:
            st, rows = ndjson_rows(
                srv.port,
                f"/v1/frames?channel={ch}&from={ts}&to={ts}&format=ndjson",
                timeout=15)
            if st != 200 or len(rows) != 1:
                missing.append((oid, st, len(rows) if isinstance(rows, list)
                                else rows))
            else:
                got = base64.b64decode(rows[0]["payload_b64"])
                if got != f"crash-payload-{oid}".encode() * 4:
                    missing.append((oid, "payload-mismatch", got[:20]))
        expect(not missing,
               f"all acked frames in cycle {cycle + 1} readable",
               f"missing={missing[:5]} (sampled {len(sample)})")

        # Sequence counter must keep increasing from the recovered value.
        st, before = json_req(srv.port, "GET", "/v1/stats")
        st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                             {"frames": [{"channel": "after-restart",
                                          "ts": 1, "payload": b64(b"ok")}]})
        expect(st in (200, 201) and body["seq"] == before["max_seq"] + 1,
               f"seq increments after restart cycle {cycle + 1}",
               f"before={before['max_seq']} new={body.get('seq')}")

    # Leftover half-written / temp files on the volume while stopped.
    srv.terminate()
    leftover = os.path.join(srv.data_dir, "batch-abc.tmp")
    with open(leftover, "wb") as fh:
        fh.write(b"half-written garbage" * 100)
    with open(os.path.join(srv.data_dir, "etilqs_deadbeef"), "wb") as fh:
        fh.write(b"sqlite temp leftover")
    srv.start()
    names = os.listdir(srv.data_dir)
    expect("batch-abc.tmp" not in names and "etilqs_deadbeef" not in names,
           "leftover temp files cleaned on startup", str(names))
    st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                        {"frames": [{"channel": "tmp-cleanup", "ts": 1,
                                     "payload": b64(b"x")}]})
    expect(st in (200, 201), "writes work after leftover cleanup")
    srv.terminate()


# ---------------------------------------------------------------------------
# Phase 5b: large live net payload ratio through HTTP + compaction
# ---------------------------------------------------------------------------

def phase_large_ratio() -> None:
    print("\n=== Phase 5b: large live payload ratio (4KiB frames) ===")
    srv = Server()
    srv.start()
    try:
        n = 2500
        plen = 4096
        channels = 8
        for b in range(0, n, 100):
            frames = []
            for i in range(b, min(b + 100, n)):
                # Deterministic payload of exactly plen bytes.
                seed = f"frame-{i}-".encode()
                pl = (seed * (plen // len(seed) + 1))[:plen]
                frames.append({"channel": f"ch{i % channels}",
                               "ts": 1_000_000 + i * 1000,
                               "payload": b64(pl)})
            st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                                {"frames": frames}, timeout=60)
            expect(st in (200, 201), f"large-ratio batch {b}",
                   f"{st} {str(body)[:120]}")
        st, compact = json_req(srv.port, "POST", "/v1/compact",
                              body={"wait": True}, timeout=180)
        expect(st == 200 and compact.get("compacted") is True,
               "large-ratio compaction ran", str(compact)[:200])
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        net = stats["net_payload_bytes"]
        vol = stats["volume_bytes"]
        limit = int(net * 1.1 + 2 * 1024 * 1024)
        ratio = vol / max(net, 1)
        print(f"  large-ratio: net={net} vol={vol} ratio={ratio:.4f} "
              f"limit={limit} files={list(stats['files'])}")
        expect(net == n * plen, "net payload equals raw live bytes",
               f"net={net} expected={n*plen}")
        expect(vol <= limit,
               "large live volume <= 1.1*net + 2MiB",
               f"vol={vol} limit={limit} ratio={ratio:.4f}")
        # Spot-check ordered read and payload integrity.
        expected_per_ch = sum(1 for i in range(n) if i % channels == 0)
        st, rows = ndjson_rows(
            srv.port,
            "/v1/frames?channel=ch0&from=0&to=1000000000000&format=ndjson",
            timeout=60)
        expect(st == 200 and len(rows) == expected_per_ch,
               "large-ratio read count per channel",
               f"st={st} n={len(rows)} expected={expected_per_ch}")
        r0 = rows[0]
        i0 = int(r0["ts"]) - 1_000_000
        seed0 = f"frame-{i0}-".encode()
        expected_pl = (seed0 * (plen // len(seed0) + 1))[:plen]
        expect(base64.b64decode(r0["payload_b64"]) == expected_pl,
               "large-ratio payload integrity")
        expect(srv.integrity_check() == "ok", "integrity ok")
    finally:
        srv.terminate()


# ---------------------------------------------------------------------------
# Phase 6b: automatic compaction convergence after gate clears (polling only)
# ---------------------------------------------------------------------------

def phase_auto_convergence() -> None:
    print("\n=== Phase 6b: auto compaction converges after snapshot release ===")
    srv = Server()
    srv.start()
    try:
        n = 1500
        plen = 2048
        for b in range(0, n, 100):
            frames = []
            for i in range(b, min(b + 100, n)):
                pl = bytes((i * 31 + j) & 0xFF for j in range(plen))
                frames.append({"channel": f"a{i % 6}",
                               "ts": 1_000_000 + i * 1000,
                               "payload": b64(pl)})
            st, _ = json_req(srv.port, "POST", "/v1/frames/batch",
                             {"frames": frames}, timeout=60)
            expect(st in (200, 201), f"auto workload batch {b}")
        # Erase most of the range to create garbage.
        for c in range(6):
            json_req(srv.port, "POST", "/v1/erases",
                     {"channel": f"a{c}", "from": 1_000_000,
                      "to": 2_600_000})

        # Hold an open snapshot (no stream) -> exclusive compaction blocked.
        st, snap = json_req(srv.port, "POST", "/v1/snapshots")
        sid = snap["snapshot_id"]
        time.sleep(1.2)  # let the background loop try and hit gate_busy
        st, compact = json_req(srv.port, "POST", "/v1/compact",
                              body={"wait": True}, timeout=15)
        expect(compact.get("reason") == "gate_busy",
               "explicit compact blocked by open snapshot", str(compact)[:160])

        # New confirmed writes while the snapshot is held must still work.
        st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                            {"frames": [{"channel": "after-hold", "ts": 1,
                                         "payload": b64(b"still-acked")}]})
        expect(st in (200, 201), "writes continue under held snapshot")

        # Release the snapshot; the background compactor (gate-clear wake +
        # busy retry) must converge the volume without any explicit compact.
        st, _ = json_req(srv.port, "DELETE", f"/v1/snapshots/{sid}")
        expect(st == 200, "snapshot released")

        deadline = time.time() + 25
        converged = False
        last = None
        while time.time() < deadline:
            st, stats = json_req(srv.port, "GET", "/v1/stats")
            last = stats
            net = stats["net_payload_bytes"]
            vol = stats["volume_bytes"]
            if net > 0 and vol <= int(net * 1.1 + 2 * 1024 * 1024):
                converged = True
                break
            time.sleep(0.5)
        print(f"  auto-converge: net={last['net_payload_bytes']} "
              f"vol={last['volume_bytes']} cycles={last['compaction']['cycles']}")
        expect(converged, "background compaction reaches size bound via polling",
               f"last net={last['net_payload_bytes']} vol={last['volume_bytes']}")

        # The post-hold write is visible and the erased bulk stays erased.
        st, rows = ndjson_rows(
            srv.port,
            "/v1/frames?channel=after-hold&from=0&to=10&format=ndjson")
        expect(st == 200 and len(rows) == 1 and
               base64.b64decode(rows[0]["payload_b64"]) == b"still-acked",
               "write under snapshot hold survives auto compaction")
        st, rows = ndjson_rows(
            srv.port,
            "/v1/frames?channel=a0&from=0&to=1000000000000&format=ndjson",
            timeout=60)
        expect(st == 200 and len(rows) == 0,
               "fully erased channel stays empty after auto compaction",
               f"n={len(rows)}")
        expect(srv.integrity_check() == "ok", "integrity ok")
    finally:
        srv.terminate()


# ---------------------------------------------------------------------------
# Phase 7: compose artefacts
# ---------------------------------------------------------------------------

def phase_compose_files() -> None:
    print("\n=== Phase 7: Docker Compose artefacts ===")
    for name in ("docker-compose.yml", "Dockerfile", "README.md"):
        expect(os.path.isfile(os.path.join(ROOT, name)),
               f"{name} exists")
    with open(os.path.join(ROOT, "docker-compose.yml"), encoding="utf-8") as fh:
        compose = fh.read()
    expect("frame-data:/data" in compose or "/data" in compose,
           "compose mounts persistent volume at /data")
    expect("8080:8080" in compose, "compose publishes 8080")
    expect("build:" in compose and "Dockerfile" in compose,
           "compose builds from Dockerfile")
    try:
        import yaml  # type: ignore
        doc = yaml.safe_load(compose)
        expect(isinstance(doc, dict) and "services" in doc
               and "frame-repo" in doc["services"],
               "docker-compose.yml parses as YAML")
        svc = doc["services"]["frame-repo"]
        expect(svc.get("volumes") and any(
            "frame-data" in str(v) for v in svc["volumes"]),
            "compose service references named volume")
    except ImportError:
        print("  (PyYAML not installed; skipped YAML parse)")


def main() -> int:
    global PASS, FAIL
    import atexit
    atexit.register(Server.kill_all)
    t0 = time.time()
    phases = [
        ("basic", lambda: phase_basic()),
        ("semantics", phase_semantics),
        ("slow-gate", phase_slow_stream_gate),
        ("concurrency", phase_concurrency),
        ("size-bound", phase_size_bound),
        ("large-ratio", phase_large_ratio),
        ("crash-recovery", phase_crash_recovery),
        ("auto-converge", phase_auto_convergence),
        ("compose-files", phase_compose_files),
    ]
    for name, fn in phases:
        print(f"\n########## PHASE {name} ##########")
        try:
            result = fn()
            if isinstance(result, Server):
                result.terminate()
        except Exception as exc:  # keep running other phases
            import traceback
            FAIL += 1
            FAILURES.append(f"phase {name} raised: {exc!r}")
            print(f"  PHASE {name} RAISED: {exc!r}")
            traceback.print_exc()
    Server.kill_all()
    print(f"\n{'='*70}")
    print(f"RESULT: {PASS} passed, {FAIL} failed in {time.time()-t0:.1f}s")
    if FAILURES:
        print("Failures:")
        for f in FAILURES:
            print(" -", f)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
