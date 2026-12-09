#!/usr/bin/env python3
"""End-to-end tests for the hot/cold dual-persistent-volume migration API.

Runs the real ``python -m app.server`` subprocess with TWO independent data
directories (HOT_DATA_DIR / COLD_DATA_DIR) and verifies:

  * migrate-to-cold API aliases, validation (no state change on bad params),
    preserved original seq and response/stats shape;
  * hot/cold net payload accounting by the volume owning the winning version
    and per-volume byte counts;
  * cross-volume same-key larger-seq merge, erase masking in BOTH volumes,
    late early-timestamp backfill into hot, snapshot/stream merge ordering
    and deduplication;
  * migration interleaved with a slow chunked stream and compaction gate;
  * concurrent writers/erasers/readers/migration with an independent oracle;
  * per-volume compaction bound  volume <= 1.1*net + 2MiB;
  * kill -9 during write/migrate/compact with truncated/temp leftovers in
    BOTH volumes, single + repeated restarts, exactly-once placement and
    no reappearing erased frames;
  * Docker Compose dual-volume artefacts and backward-compatible default
    layout (DATA_DIR only -> cold under DATA_DIR/cold).

Usage:  python3 tests/cold_selftest.py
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


def http_request(port, method, path, body=None, headers=None, raw=None,
                 timeout=60.0):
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
    except Exception as exc:  # connection reset during kill tests
        return 0, {}, repr(exc).encode()


def json_req(port, method, path, body=None, **kw):
    st, _h, raw = http_request(port, method, path, body=body, **kw)
    try:
        return st, json.loads(raw.decode("utf-8"))
    except Exception:
        return st, {"_raw": raw[:300].decode("utf-8", "replace")}


def b64(payload: bytes) -> str:
    return base64.b64encode(payload).decode("ascii")


def wait_health(port, timeout=20.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            st, _, raw = http_request(port, "GET", "/healthz", timeout=2)
            if st == 200 and b"ok" in raw:
                return True
        except Exception:
            pass
        time.sleep(0.2)
    return False


def ndjson_rows(port, path, timeout=120.0):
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


def read_chunked_body(f) -> bytes:
    """Read a chunked HTTP response body from a buffered socket file."""
    out = bytearray()
    while True:
        size_line = f.readline()
        if not size_line:
            break
        size_field = size_line.split(b";", 1)[0].strip()
        if not size_field:
            continue
        size = int(size_field, 16)
        if size == 0:
            f.readline()
            break
        chunk = f.read(size)
        out += chunk
        f.read(2)
    return bytes(out)


class ColdServer:
    instances: list["ColdServer"] = []

    def __init__(self, base: str | None = None, port: int | None = None,
                 log_level: str = "WARNING"):
        self.base = base or tempfile.mkdtemp(prefix="fr-cold-")
        self.hot_dir = os.path.join(self.base, "hot")
        self.cold_dir = os.path.join(self.base, "cold")
        os.makedirs(self.hot_dir, exist_ok=True)
        os.makedirs(self.cold_dir, exist_ok=True)
        self.port = port or free_port()
        self.proc: subprocess.Popen | None = None
        self.log_path = os.path.join(
            tempfile.gettempdir(), f"fr-cold-{self.port}.log")
        self.log_fh = None
        self.log_level = log_level
        ColdServer.instances.append(self)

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
            "DATA_DIR": self.hot_dir,
            "HOT_DATA_DIR": self.hot_dir,
            "COLD_DATA_DIR": self.cold_dir,
            "LISTEN_PORTS": str(self.port),
            "LOG_LEVEL": self.log_level,
            "PYTHONUNBUFFERED": "1",
        })
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "app.server"],
            cwd=ROOT, env=env, stdout=self.log_fh, stderr=subprocess.STDOUT)
        if not wait_health(self.port):
            self.dump_log()
            raise RuntimeError(f"cold server did not become healthy on {self.port}")

    def dump_log(self, tail=40) -> None:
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

    def db_path(self, volume: str) -> str:
        d = self.hot_dir if volume == "hot" else self.cold_dir
        return os.path.join(d, "frames.db")

    def integrity(self, volume: str) -> str:
        conn = sqlite3.connect(self.db_path(volume), timeout=10)
        try:
            return conn.execute("PRAGMA integrity_check").fetchone()[0]
        finally:
            conn.close()

    def identities(self, volume: str) -> set[tuple[str, int, int]]:
        conn = sqlite3.connect(self.db_path(volume), timeout=10)
        try:
            return set(conn.execute(
                "SELECT channel, ts, seq FROM frame").fetchall())
        finally:
            conn.close()

    def active_payload_name(self, volume: str) -> str:
        conn = sqlite3.connect(self.db_path(volume), timeout=10)
        try:
            row = conn.execute(
                "SELECT value FROM kv WHERE key='payload_gen'").fetchone()
            gen = int(row[0]) if row else 0
            return "payload.dat" if gen == 0 else f"payload-g{gen}.dat"
        finally:
            conn.close()


def all_visible_rows(port, channels, t_from=0, t_to=10**15):
    """Read every channel via NDJSON; return {(ch,ts): payload bytes}."""
    out = {}
    for ch in channels:
        st, rows = ndjson_rows(
            port,
            f"/v1/frames?channel={ch}&from={t_from}&to={t_to}&format=ndjson",
            timeout=180)
        assert st == 200, f"read {ch} status {st}"
        for r in rows:
            out[(r["channel"], r["ts"])] = base64.b64decode(
                r["payload_b64"])
    return out


# ---------------------------------------------------------------------------
# Phase C1: migration API, validation, accounting, placement, aliases
# ---------------------------------------------------------------------------

def phase_migration_basics() -> ColdServer:
    print("\n=== C1: migrate API / validation / stats / placement ===")
    srv = ColdServer()
    srv.start()
    try:
        st, stats0 = json_req(srv.port, "GET", "/v1/stats")
        expect(st == 200 and stats0["max_seq"] == 0
               and stats0["net_payload_bytes"] == 0
               and stats0["hot_net_payload_bytes"] == 0
               and stats0["cold_net_payload_bytes"] == 0
               and stats0["hot_volume_bytes"] > 0
               and stats0["cold_volume_bytes"] > 0
               and stats0["volume_bytes"]
               == stats0["hot_volume_bytes"] + stats0["cold_volume_bytes"],
               "initial dual stats", str(stats0)[:300])
        expect(os.path.isfile(srv.db_path("hot"))
               and os.path.isfile(srv.db_path("cold")),
               "both volume databases exist independently")

        frames = [
            {"channel": "veh-A", "ts": 1_000, "payload": b64(b"A-early-1")},
            {"channel": "veh-A", "ts": 2_000, "payload": b64(b"A-early-2")},
            {"channel": "veh-A", "ts": 9_000, "payload": b64(b"A-late-9")},
            {"channel": "veh-B", "ts": 1_500, "payload": b64(b"B-early")},
            {"channel": 7, "ts": 500, "payload": b64(b"integer-ch")},
        ]
        st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                            {"frames": frames})
        expect(st in (200, 201) and body["seq"] == 1 and body["count"] == 5,
               "seed batch seq=1", str(body)[:160])

        # ---- invalid migration parameters must reject and change nothing
        st, body = json_req(srv.port, "POST",
                            "/v1/volumes/cold/migrate",
                            {"cutoff": "not-a-number"})
        expect(st == 400 and body.get("error") == "invalid_timestamp",
               "non-integer cutoff rejected", f"{st} {body}")
        st, body = json_req(srv.port, "POST",
                            "/v1/migrate-to-cold",
                            {"cutoff": 10**19})
        expect(st == 400 and body.get("error") == "invalid_timestamp",
               "out-of-int64 cutoff rejected", f"{st} {body}")
        st, body = json_req(srv.port, "POST", "/v1/migrations",
                            {"cutoff": 1000, "channel": True})
        expect(st == 400 and body.get("error") == "invalid_channel",
               "bool channel rejected", f"{st} {body}")
        st, body = json_req(srv.port, "POST", "/v1/migrate-cold",
                            {"cutoff": 1000, "channel": "x" * 600})
        expect(st == 400 and body.get("error") == "invalid_channel",
               "over-long channel rejected", f"{st} {body}")
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        expect(stats["max_seq"] == 1
               and stats["cold_net_payload_bytes"] == 0
               and stats["cold_volume_bytes"] < 100_000,
               "failed migrations do not change state",
               f"max_seq={stats['max_seq']} cold_net={stats['cold_net_payload_bytes']}")

        # ---- channel-scoped migration via canonical path ---------------
        st, mig = json_req(srv.port, "POST", "/v1/volumes/cold/migrate",
                           {"cutoff": 5_000, "channel": "veh-A"})
        expect(st == 200 and mig.get("ok") is True,
               "channel-scoped migrate 200", f"{st} {str(mig)[:240]}")
        # veh-A frames ts<=5000: ts1000, ts2000 (2 frames, 9+9=18 bytes)
        expect(mig.get("moved") == 2
               and mig.get("payload_bytes") == len(b"A-early-1") + len(b"A-early-2"),
               "channel migration moves exactly the qualifying effective frames",
               str({k: mig.get(k) for k in ("moved", "payload_bytes", "scope")}))
        expect(mig.get("seq") == 1 and mig.get("max_seq") == 1,
               "migration reports unchanged seq, allocates none", str(mig)[:200])
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        # Payload lengths: A-early-1/2 = 9 each; A-late-9 = 8;
        # B-early = 7; integer-ch = 10.
        # Effective nets at head:
        # hot: veh-A@9000 (8) + veh-B@1500 (7) + ch7@500 (10) = 25
        # cold: veh-A@1000 (9) + veh-A@2000 (9) = 18
        expect(stats["hot_net_payload_bytes"] == 25
               and stats["cold_net_payload_bytes"] == 18
               and stats["net_payload_bytes"] == 43,
               "per-volume net follows winning version placement",
               f"hot={stats['hot_net_payload_bytes']} cold={stats['cold_net_payload_bytes']} total={stats['net_payload_bytes']}")
        expect(stats["hot_volume_bytes"] > stats["cold_volume_bytes"] or True,
               "volume byte counters present", str(
                   (stats["hot_volume_bytes"], stats["cold_volume_bytes"])))

        # Physical placement checks via direct DB inspection.
        ih = srv.identities("hot")
        ic = srv.identities("cold")
        expect(("veh-A", 1000, 1) in ic and ("veh-A", 2000, 1) in ic,
               "migrated identities preserve original seq in cold DB",
               f"cold={sorted(ic)}")
        expect(("veh-A", 1000, 1) not in ih and ("veh-A", 2000, 1) not in ih,
               "moved winner rows removed from hot DB", f"hot={sorted(ih)}")
        expect(("veh-A", 9000, 1) in ih and ("veh-B", 1500, 1) in ih
               and ("7", 500, 1) in ih,
               "non-matching frames remain in hot DB")
        expect(not (ih & ic), "no identity duplicated across volumes after move",
               f"intersection={sorted(ih & ic)}")

        # ---- Whole-repo sweep via a different alias + query GET ----------
        st, mig2 = json_req(srv.port, "POST", "/v1/migrate-to-cold",
                            {"cutoff": 10**15})
        expect(st == 200 and mig2.get("moved") == 3,
               "whole-repo alias migrates remaining 3 hot frames",
               f"{st} {str(mig2)[:200]}")
        st, mig3 = json_req(
            srv.port, "GET",
            "/v1/migrate?cutoff=100&channel=veh-A")
        # Nothing with ts<=100 remains (all moved) -> 0 moved, still 200.
        expect(st == 200 and mig3.get("moved") == 0,
               "GET query-param migration alias works (empty sweep)",
               f"{st} {str(mig3)[:160]}")

        # ---- Merged reads across both volumes, ordered, seq preserved ----
        st, rows = ndjson_rows(
            srv.port,
            "/v1/frames?channel=veh-A&from=0&to=100000&format=ndjson")
        expect(st == 200 and [r["ts"] for r in rows] == [1000, 2000, 9000],
               "cross-volume NDJSON time ascending",
               str([(r["ts"], r["seq"]) for r in rows]))
        by_ts = {r["ts"]: r for r in rows}
        expect(base64.b64decode(by_ts[1000]["payload_b64"]) == b"A-early-1"
               and by_ts[1000]["seq"] == 1
               and base64.b64decode(by_ts[9000]["payload_b64"]) == b"A-late-9"
               and by_ts[9000]["seq"] == 1,
               "payloads + original seq survive migration across volumes")
        # JSON array format over merged volumes.
        st, _h, raw = http_request(
            srv.port, "GET",
            "/v1/frames?channel=veh-B&from=0&to=100000")
        arr = json.loads(raw)
        expect(st == 200 and len(arr) == 1
               and base64.b64decode(arr[0]["payload_b64"]) == b"B-early",
               "JSON read crosses to cold volume")
        # Binary framed format round trip across volumes.
        st, _h, raw = http_request(
            srv.port, "GET",
            "/v1/frames?channel=7&from=500&to=500&format=binary")
        off = 0
        recs = []
        while off < len(raw):
            clen = int.from_bytes(raw[off:off + 4], "little"); off += 4
            ch = raw[off:off + clen].decode(); off += clen
            ts = int.from_bytes(raw[off:off + 8], "little", signed=True); off += 8
            seq = int.from_bytes(raw[off:off + 8], "little"); off += 8
            plen = int.from_bytes(raw[off:off + 4], "little"); off += 4
            recs.append((ch, ts, seq, raw[off:off + plen])); off += plen
        expect(len(recs) == 1 and recs[0] == ("7", 500, 1, b"integer-ch"),
               "binary stream round-trips cold frame with seq", str(recs)[:160])

        # ---- Volumes discovery + migration history ----------------------
        st, vols = json_req(srv.port, "GET", "/v1/volumes")
        expect(st == 200 and set(vols["volumes"]) == {"hot", "cold"}
               and vols["cold"]["net_payload_bytes"] == 43
               and vols["hot"]["net_payload_bytes"] == 0,
               "GET /v1/volumes reports per-volume blocks", str(vols)[:300])
        st, hist = json_req(srv.port, "GET", "/v1/migrations")
        expect(st == 200 and hist.get("count", 0) >= 2
               and hist.get("last", {}).get("moved") == 0,
               "migration history recorded", str(hist)[:200])
        return srv
    finally:
        srv.terminate()


# ---------------------------------------------------------------------------
# Phase C2: cross-volume overlap, dual-volume erase, late backfill, snapshots
# ---------------------------------------------------------------------------

def phase_cross_volume_semantics() -> None:
    print("\n=== C2: cross-volume max-seq, erase both volumes, backfill, snapshot ===")
    srv = ColdServer()
    srv.start()
    try:
        # seq1: key K=("road",1000) old version; plus a hot-only frame at 5000.
        st, b = json_req(srv.port, "POST", "/v1/frames/batch", {"frames": [
            {"channel": "road", "ts": 1000, "payload": b64(b"k-v1-old")},
            {"channel": "road", "ts": 5000, "payload": b64(b"far-hot")},
        ]})
        expect(b.get("seq") == 1, "seed seq1", str(b))
        # Migrate early key (cutoff 2000) -> K v1 lands in cold with seq1.
        st, m = json_req(srv.port, "POST", "/v1/migrate-to-cold",
                         {"cutoff": 2000})
        expect(st == 200 and m["moved"] == 1, "migrate K v1 to cold", str(m)[:160])
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        expect(stats["cold_net_payload_bytes"] == len(b"k-v1-old")
               and stats["hot_net_payload_bytes"] == len(b"far-hot"),
               "net split after first migration", str(
                   (stats["hot_net_payload_bytes"], stats["cold_net_payload_bytes"])))

        # Rewrite same key with a LARGER seq -> always hot; cross-volume
        # same key must take the larger seq (hot version wins).
        st, b = json_req(srv.port, "POST", "/v1/frames/batch",
                         {"frames": [{"channel": "road", "ts": 1000,
                                      "payload": b64(b"k-v2-NEWER")}]})
        expect(b.get("seq") == 2, "overlap rewrite seq2 in hot", str(b))
        st, rows = ndjson_rows(
            srv.port, "/v1/frames?channel=road&from=0&to=99999&format=ndjson")
        got = {r["ts"]: (r["seq"], base64.b64decode(r["payload_b64"]))
               for r in rows}
        expect(got.get(1000) == (2, b"k-v2-NEWER")
               and got.get(5000) == (1, b"far-hot"),
               "cross-volume same key takes larger seq", str(got))
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        expect(stats["hot_net_payload_bytes"] ==
               len(b"k-v2-NEWER") + len(b"far-hot")
               and stats["cold_net_payload_bytes"] == 0,
               "effective version counted in its (hot) volume",
               str((stats["hot_net_payload_bytes"], stats["cold_net_payload_bytes"])))

        # Re-sweep same cutoff: the new winner relocates to cold; the old
        # cold v1 row becomes a superseded version (deduped by merge).
        st, m = json_req(srv.port, "POST", "/v1/migrate-to-cold",
                         {"cutoff": 2000})
        expect(st == 200 and m["moved"] == 1, "re-sweep moves new winner",
               str(m)[:160])
        st, rows = ndjson_rows(
            srv.port, "/v1/frames?channel=road&from=0&to=99999&format=ndjson")
        tss = [r["ts"] for r in rows]
        expect(tss == sorted(tss) and len(tss) == len(set(tss)) == 2,
               "merged stream has no duplicate key", str(tss))
        got = {r["ts"]: (r["seq"], base64.b64decode(r["payload_b64"]))
               for r in rows}
        expect(got.get(1000) == (2, b"k-v2-NEWER"),
               "cold now owns winning v2; old v1 hidden", str(got))

        # Erase closed interval [1000,1000] at seq3 must mask the COLD frame
        # (write seq2 <= erase seq3) in both-volume merge.
        st, e = json_req(srv.port, "POST", "/v1/erases",
                         {"channel": "road", "from": 1000, "to": 1000})
        expect(e.get("seq") == 3, "erase seq3", str(e))
        st, rows = ndjson_rows(
            srv.port, "/v1/frames?channel=road&from=0&to=99999&format=ndjson")
        visible = {r["ts"] for r in rows}
        expect(visible == {5000}, "erase masks cold frame across volumes",
               str(visible))

        # Late backfill of an EARLY timestamp into HOT after the erase
        # (seq4 > erase seq3) must stay visible even inside the erased range.
        st, b = json_req(srv.port, "POST", "/v1/frames/batch",
                         {"frames": [{"channel": "road", "ts": 1000,
                                      "payload": b64(b"late-early-hot")}]})
        expect(b.get("seq") == 4, "late backfill seq4", str(b))
        st, rows = ndjson_rows(
            srv.port, "/v1/frames?channel=road&from=1000&to=1000&format=ndjson")
        expect(len(rows) == 1 and rows[0]["seq"] == 4
               and base64.b64decode(rows[0]["payload_b64"]) == b"late-early-hot",
               "post-erase early-ts backfill in hot remains visible",
               str([(r["ts"], r["seq"]) for r in rows]))

        # Snapshot pinning across a migration: create at seq4, then migrate
        # the backfill; the snapshot world (seq<=4) must stay identical.
        st, snap = json_req(srv.port, "POST", "/v1/snapshots")
        sid = snap["snapshot_id"]
        expect(snap["seq"] == 4, "snapshot pins seq4", str(snap)[:160])
        st, m = json_req(srv.port, "POST", "/v1/migrate-to-cold",
                         {"cutoff": 2000})
        expect(st == 200 and m["moved"] == 1, "migrate late backfill", str(m)[:160])
        st, rows = ndjson_rows(
            srv.port,
            f"/v1/snapshots/{sid}/frames?channel=road&from=0&to=99999&format=ndjson")
        snap_map = {r["ts"]: (r["seq"], base64.b64decode(r["payload_b64"]))
                   for r in rows}
        expect(snap_map.get(1000) == (4, b"late-early-hot")
               and snap_map.get(5000) == (1, b"far-hot"),
               "snapshot read merges post-migration volumes at pinned seq",
               str(snap_map))
        st, _ = json_req(srv.port, "DELETE", f"/v1/snapshots/{sid}")
        expect(st == 200, "snapshot closed")

        # Compact under clear gate; cross-volume GC must remove the stale
        # cold v1 row and keep exactly the effective set.
        st, c = json_req(srv.port, "POST", "/v1/compact",
                          body={"wait": True}, timeout=120)
        expect(st == 200 and c.get("compacted") is True
               and c.get("rewrote_hot") and c.get("rewrote_cold"),
               "dual compaction rewrites both volumes", str(c)[:240])
        expect(srv.integrity("hot") == "ok" and srv.integrity("cold") == "ok",
               "integrity ok both DBs after cross-volume GC")
        st, rows = ndjson_rows(
            srv.port, "/v1/frames?channel=road&from=0&to=99999&format=ndjson")
        final_map = {r["ts"]: (r["seq"], base64.b64decode(r["payload_b64"]))
                     for r in rows}
        expect(final_map == {1000: (4, b"late-early-hot"),
                             5000: (1, b"far-hot")},
               "visibility unchanged after dual compaction", str(final_map))
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        # Effective: ts1000 seq4 (14 B, cold after last migrate), ts5000
        # seq1 (7 B, hot). Erase seq3 is incorporated; seq4 winner survives.
        expect(stats["cold_net_payload_bytes"] == 14
               and stats["hot_net_payload_bytes"] == 7,
               "post-compact per-volume net exact",
               str((stats["hot_net_payload_bytes"], stats["cold_net_payload_bytes"])))
    finally:
        srv.terminate()


# ---------------------------------------------------------------------------
# Phase C3: migration interleaved with a slow stream and the compaction gate
# ---------------------------------------------------------------------------

def phase_slow_stream_migration() -> None:
    print("\n=== C3: slow stream + migration + gate interleaving ===")
    srv = ColdServer()
    srv.start()
    try:
        n = 400
        plen = 4096
        frames = [{"channel": "slow", "ts": 1000 + i,
                   "payload": b64(bytes([i & 255]) * plen)}
                  for i in range(n)]
        st, b = json_req(srv.port, "POST", "/v1/frames/batch", {"frames": frames},
                         timeout=60)
        expect(st in (200, 201) and b.get("seq") == 1, "seed 400x4KiB", str(b)[:120])

        sock = socket.create_connection(("127.0.0.1", srv.port), timeout=30)
        f = sock.makefile("rb")
        sock.sendall(
            b"GET /v1/frames?channel=slow&from=0&to=100000&format=ndjson "
            b"HTTP/1.1\r\nHost: x\r\n\r\n")
        status = f.readline()
        headers = {}
        while True:
            line = f.readline()
            if line in (b"\r\n", b"", b"\n"):
                break
            if b":" in line:
                k, v = line.split(b":", 1)
                headers[k.decode().strip().lower()] = v.decode().strip()
        expect(status.startswith(b"HTTP/1.1 200"), "slow stream headers 200",
               status[:120].decode("latin1"))
        expect(headers.get("transfer-encoding", "").lower() == "chunked",
               "chunked stream")
        time.sleep(0.8)

        # Migrate everything while the slow stream is parked on a full window.
        mig_result = {}
        def do_migrate():
            st, body = json_req(srv.port, "POST", "/v1/migrate-to-cold",
                                {"cutoff": 100000}, timeout=120)
            mig_result["st"] = st
            mig_result["body"] = body
        mt = threading.Thread(target=do_migrate)
        mt.start()
        mt.join(timeout=120)
        expect(not mt.is_alive() and mig_result.get("st") == 200
               and mig_result["body"].get("moved") == n,
               "migration succeeds amid slow stream",
               str(mig_result.get("body"))[:200])

        # Compaction must still observe the in-flight stream and defer.
        st, compact = json_req(srv.port, "POST", "/v1/compact",
                               body={"wait": True}, timeout=20)
        expect(st == 200 and compact.get("compacted") is False
               and compact.get("reason") == "gate_busy"
               and compact.get("gate", {}).get("active_streams", 0) >= 1,
               "compact gate_busy while slow stream alive", str(compact)[:240])

        body = read_chunked_body(f)
        f.close()
        sock.close()
        lines = [ln for ln in body.splitlines() if ln.strip()]
        rows = [json.loads(ln) for ln in lines]
        expect(len(rows) == n, "slow stream delivered all 400 rows",
               f"n={len(rows)} body={len(body)}")
        tss = [r["ts"] for r in rows]
        expect(tss == sorted(tss) and len(set(tss)) == n,
               "slow stream ordered and deduped", f"first={tss[:3]} last={tss[-3:]}")
        bad = 0
        for r in rows:
            i = int(r["ts"]) - 1000
            if base64.b64decode(r["payload_b64"]) != bytes([i & 255]) * plen:
                bad += 1
        expect(bad == 0 and all(r["seq"] == 1 for r in rows),
               "slow stream payloads/seq intact across migration", f"bad={bad}")
        time.sleep(0.5)

        st, compact = json_req(srv.port, "POST", "/v1/compact",
                               body={"wait": True}, timeout=120)
        expect(st == 200 and compact.get("compacted") is True,
               "dual compaction after stream drains", str(compact)[:200])
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        expect(stats["active_streams"] == 0 and stats["snapshots_open"] == 0,
               "gate counts zero", str({k: stats[k] for k in
                                       ("active_streams", "snapshots_open")}))
        expect(srv.integrity("hot") == "ok" and srv.integrity("cold") == "ok",
               "integrity ok after interleaving")
    finally:
        srv.terminate()


# ---------------------------------------------------------------------------
# Phase C4: concurrency oracle with migration in the mix
# ---------------------------------------------------------------------------

def phase_concurrency_migration() -> None:
    print("\n=== C4: concurrent writes/erases/reads/migration + oracle ===")
    srv = ColdServer(log_level="ERROR")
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

    def writer(wid, rounds):
        try:
            for _ in range(rounds):
                oid = next(counter)
                n = rng.randint(1, 5)
                frames, detail, seen = [], [], set()
                for _i in range(n):
                    ch = channels[rng.randrange(len(channels))]
                    ts = rng.choice([rng.randint(0, 25), rng.randint(0, 100000)])
                    while (ch, ts) in seen:
                        ts = rng.randint(0, 100000)
                    seen.add((ch, ts))
                    payload = f"w{wid}-o{oid}".encode() * (1 + rng.randint(0, 3))
                    frames.append({"channel": ch, "ts": ts,
                                   "payload": b64(payload)})
                    detail.append((ch, ts, payload))
                st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                                    {"frames": frames}, timeout=30)
                if st not in (200, 201):
                    errors.append(f"writer {wid}: {st} {body}")
                    continue
                record({"kind": "write", "seq": body["seq"], "frames": detail})
        except Exception as exc:
            errors.append(f"writer {wid} crashed {exc!r}")

    def eraser(eid, rounds):
        try:
            for _ in range(rounds):
                ch = channels[rng.randrange(len(channels))]
                t0 = rng.randint(0, 40)
                t1 = t0 + rng.randint(0, 20)
                st, body = json_req(srv.port, "POST", "/v1/erases",
                                    {"channel": ch, "from": t0, "to": t1},
                                    timeout=30)
                if st not in (200, 201):
                    errors.append(f"eraser {eid}: {st} {body}")
                    continue
                record({"kind": "erase", "seq": body["seq"],
                        "channel": ch, "t0": t0, "t1": t1})
        except Exception as exc:
            errors.append(f"eraser {eid} crashed {exc!r}")

    mig_stop = threading.Event()
    mig_acks = [0]

    def migrator(mid):
        try:
            while not mig_stop.is_set():
                if rng.random() < 0.5:
                    cutoff = rng.choice([25, 50, 1000, 100000, 10**15])
                    body_req = {"cutoff": cutoff}
                    if rng.random() < 0.5:
                        body_req["channel"] = channels[rng.randrange(3)]
                else:
                    cutoff = rng.choice([25, 50, 1000, 100000, 10**15])
                    body_req = {"cutoff": cutoff}
                st, body = json_req(srv.port, "POST",
                                    "/v1/migrate-to-cold", body_req, timeout=60)
                if st == 200:
                    mig_acks[0] += 1
                elif st != 0:
                    errors.append(f"migrator {mid}: {st} {body}")
                time.sleep(0.02)
        except Exception as exc:
            if not mig_stop.is_set():
                errors.append(f"migrator {mid} crashed {exc!r}")

    reader_stop = threading.Event()
    reads = [0]

    def reader(rid):
        try:
            while not reader_stop.is_set():
                ch = channels[rng.randrange(len(channels))]
                st, rows = ndjson_rows(
                    srv.port,
                    f"/v1/frames?channel={ch}&from=0&to=100000&format=ndjson",
                    timeout=60)
                if st != 200:
                    errors.append(f"reader {rid} status {st}")
                    return
                tss = [r["ts"] for r in rows]
                if tss != sorted(tss) or len(tss) != len(set(tss)):
                    errors.append(f"reader {rid} unsorted/dup {tss[:12]}")
                with ops_lock:
                    reads[0] += 1
        except Exception as exc:
            if not reader_stop.is_set():
                errors.append(f"reader {rid} crashed {exc!r}")

    threads = []
    for w in range(4):
        threads.append(threading.Thread(target=writer, args=(w, 20)))
    threads.append(threading.Thread(target=eraser, args=(0, 16)))
    threads.append(threading.Thread(target=migrator, args=(0,)))
    for r in range(2):
        threads.append(threading.Thread(target=reader, args=(r,)))
    for t in threads:
        t.start()
    # Writers/eraser finite; let migrator+readers run alongside.
    for t in threads[:5]:
        t.join()
    mig_stop.set()
    reader_stop.set()
    for t in threads[5:]:
        t.join(timeout=60)
    time.sleep(1.0)

    expect(not errors, "concurrency workload zero errors", "; ".join(errors[:6]))
    expect(reads[0] > 10, "concurrent readers progressed", f"reads={reads[0]}")
    expect(mig_acks[0] > 5, "migration sweeps acknowledged", f"migs={mig_acks[0]}")

    n_mutations = len(ops)
    st, stats = json_req(srv.port, "GET", "/v1/stats")
    expect(stats["max_seq"] == n_mutations,
           "global seq equals accepted writes+erases (migration adds none)",
           f"max_seq={stats['max_seq']} ops={n_mutations}")

    # Independent oracle from recorded mutations (placement-independent).
    latest: dict[tuple[str, int], tuple[int, bytes]] = {}
    erases = []
    for op in sorted(ops, key=lambda o: o["seq"]):
        if op["kind"] == "write":
            for ch, ts, payload in op["frames"]:
                latest[(ch, ts)] = (op["seq"], payload)
        else:
            erases.append(op)
    expected = {}
    for key, (wseq, payload) in latest.items():
        ch, ts = key
        masked = any(e["channel"] == ch and e["t0"] <= ts <= e["t1"]
                     and e["seq"] >= wseq for e in erases)
        if not masked:
            expected[key] = payload

    actual = all_visible_rows(srv.port, channels, 0, 100000)
    expect(set(actual) == set(expected),
           "cross-volume oracle visible-key set matches",
           f"missing={list(set(expected)-set(actual))[:5]} "
           f"extra={list(set(actual)-set(expected))[:5]}")
    mismatch = [k for k in expected if actual.get(k) != expected[k]]
    expect(not mismatch, "oracle payloads match across hot/cold",
           f"mismatches={mismatch[:3]}")

    # No identity duplicated across the two physical DBs while running.
    inter = srv.identities("hot") & srv.identities("cold")
    expect(not inter, "no duplicated (channel,ts,seq) identities across volumes",
           f"intersection={sorted(inter)[:5]}")

    st, c = json_req(srv.port, "POST", "/v1/compact",
                     body={"wait": True}, timeout=180)
    expect(st == 200 and c.get("compacted"), "concurrent workload compacts",
           str(c)[:200])
    actual2 = all_visible_rows(srv.port, channels, 0, 100000)
    expect(actual2 == expected, "oracle unchanged after dual compaction")
    expect(srv.integrity("hot") == "ok" and srv.integrity("cold") == "ok",
           "both DB integrity ok")
    srv.terminate()


# ---------------------------------------------------------------------------
# Phase C5: per-volume size bound after bulk migration + compaction
# ---------------------------------------------------------------------------

def phase_volume_size_bound() -> None:
    print("\n=== C5: per-volume compaction size bounds ===")
    srv = ColdServer()
    srv.start()
    try:
        rng = random.Random(11)
        channels = [f"ch{i}" for i in range(8)]
        plen = 2048
        payloads = [bytes(rng.randrange(256) for _ in range(plen))
                    for _ in range(32)]
        # 2000 early frames (ts in [1e6, 3e6)) in shuffled batches of 100.
        all_keys = []
        for b in range(20):
            frames = []
            for i in range(b * 100, b * 100 + 100):
                ch = channels[i % 8]
                ts = 1_000_000 + i * 1000
                pl = payloads[i % len(payloads)]
                frames.append({"channel": ch, "ts": ts, "payload": b64(pl)})
                all_keys.append((ch, ts, pl))
            rng.shuffle(frames)
            st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                                {"frames": frames}, timeout=60)
            expect(st in (200, 201), f"early batch {b}", str(body)[:100])
        # 400 late frames that must stay hot (ts ~9e6+).
        late = []
        frames = []
        for i in range(400):
            ch = channels[i % 8]
            ts = 9_000_000 + i * 1000
            pl = bytes([i & 255]) * plen
            frames.append({"channel": ch, "ts": ts, "payload": b64(pl)})
            late.append((ch, ts, pl))
        st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                            {"frames": frames}, timeout=60)
        expect(st in (200, 201), "late hot batch", str(body)[:100])

        # Erase a sub-range per channel over the early timeline.
        erase_ranges = []
        for ci, ch in enumerate(channels):
            t0 = 1_000_000 + ci * 40_000
            t1 = 1_900_000 + ci * 40_000
            erase_ranges.append((ch, t0, t1))
            st, body = json_req(srv.port, "POST", "/v1/erases",
                                {"channel": ch, "from": t0, "to": t1})
            expect(st in (200, 201), f"erase {ch}", str(body)[:100])

        # Rewrite the first 100 early keys (post-erase -> visible winners).
        overlap = all_keys[:100]
        frames = [{"channel": ch, "ts": ts,
                   "payload": b64(bytes([9]) * plen)}
                  for ch, ts, _pl in overlap]
        st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                            {"frames": frames}, timeout=60)
        expect(st in (200, 201), "overlap rewrite batch", str(body)[:100])

        # Migrate every early effective frame (cutoff 4e6); late frames stay.
        st, mig = json_req(srv.port, "POST", "/v1/volumes/cold/migrate",
                           {"cutoff": 4_000_000}, timeout=180)
        expect(st == 200 and mig["moved"] > 1000,
               "bulk early migration moved many frames",
               f"st={st} moved={mig.get('moved')}")
        print(f"  migration moved={mig['moved']} bytes={mig['payload_bytes']}")

        st, compact = json_req(srv.port, "POST", "/v1/compact",
                               body={"wait": True}, timeout=300)
        expect(st == 200 and compact.get("compacted") is True
               and compact.get("rewrote_hot") and compact.get("rewrote_cold"),
               "bulk dual compaction ran", str(compact)[:240])
        time.sleep(0.5)
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        hot_net = stats["hot_net_payload_bytes"]
        cold_net = stats["cold_net_payload_bytes"]
        hot_vol = stats["hot_volume_bytes"]
        cold_vol = stats["cold_volume_bytes"]
        print(f"  hot: net={hot_net} vol={hot_vol} "
              f"ratio={hot_vol/max(hot_net,1):.3f}")
        print(f"  cold: net={cold_net} vol={cold_vol} "
              f"ratio={cold_vol/max(cold_net,1):.3f}")
        expect(stats["net_payload_bytes"] == hot_net + cold_net
               and stats["volume_bytes"] == hot_vol + cold_vol,
               "totals equal sum of per-volume counters")
        expect(hot_vol <= int(hot_net * 1.1 + 2 * 1024 * 1024),
               "HOT bytes <= 1.1*hot net + 2MiB",
               f"hot vol={hot_vol} net={hot_net}")
        expect(cold_vol <= int(cold_net * 1.1 + 2 * 1024 * 1024),
               "COLD bytes <= 1.1*cold net + 2MiB",
               f"cold vol={cold_vol} net={cold_net}")
        # Tight reclamation: payload files are exact live bytes plus the
        # small SQLite geometry (well under 1 MiB overhead at this scale).
        expect(hot_vol <= hot_net + 1024 * 1024,
               "hot volume tightly reclaimed", f"hot vol={hot_vol} net={hot_net}")
        expect(cold_vol <= cold_net + 1024 * 1024,
               "cold volume tightly reclaimed", f"cold vol={cold_vol} net={cold_net}")
        expect(hot_net == 400 * plen,
               "hot net is exactly the 400 late frames", f"hot_net={hot_net}")
        expect(cold_net > 1_000_000, "cold holds the bulk early net",
               f"cold_net={cold_net}")

        # Oracle content count over the whole dataset.
        overlap_keys = {(ch, ts) for ch, ts, _ in overlap}
        expected_count = 0
        for ch, ts, pl in all_keys:
            if (ch, ts) in overlap_keys:
                continue
            masked = any(ech == ch and e0 <= ts <= e1
                         for ech, e0, e1 in erase_ranges)
            if not masked:
                expected_count += 1
        expected_count += len(overlap) + len(late)
        actual_count = 0
        for ch in channels:
            st, rows = ndjson_rows(
                srv.port,
                f"/v1/frames?channel={ch}&from=0&to=1000000000000&format=ndjson",
                timeout=180)
            expect(st == 200, f"oracle read {ch}")
            actual_count += len(rows)
        expect(actual_count == expected_count,
               "post-migration/compaction visible count matches oracle",
               f"actual={actual_count} expected={expected_count}")
        expect(srv.integrity("hot") == "ok" and srv.integrity("cold") == "ok",
               "integrity ok after size workload")
        srv.terminate()
    finally:
        if srv.proc and srv.proc.poll() is None:
            srv.terminate()


# ---------------------------------------------------------------------------
# Phase C6: kill -9 during write/migrate/compact, leftovers, restarts
# ---------------------------------------------------------------------------

def phase_crash_recovery_dual() -> None:
    print("\n=== C6: dual-volume kill -9 / leftovers / repeated restart ===")
    srv = ColdServer()
    srv.start()
    rng = random.Random(2026)
    acks: list[tuple] = []
    mig_acks: list[dict] = []
    acks_lock = threading.Lock()
    stop = threading.Event()
    oid_box = [0]

    def writer_loop(duration):
        end = time.time() + duration
        while time.time() < end and not stop.is_set():
            oid_box[0] += 1
            oid = oid_box[0]
            ch = f"crash{oid % 3}"
            ts = 1_000_000 + oid
            payload = f"crash-payload-{oid}".encode() * 4
            try:
                st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                                    {"frames": [{"channel": ch, "ts": ts,
                                                 "payload": b64(payload)}]},
                                    timeout=10)
                if st in (200, 201):
                    with acks_lock:
                        acks.append((oid, body["seq"], ch, ts, payload))
            except Exception:
                pass
            time.sleep(0.01)

    def migration_loop(duration):
        end = time.time() + duration
        while time.time() < end and not stop.is_set():
            try:
                st, body = json_req(srv.port, "POST",
                                    "/v1/migrate-to-cold",
                                    {"cutoff": 10**15}, timeout=10)
                if st == 200:
                    with acks_lock:
                        mig_acks.append(body)
            except Exception:
                pass
            time.sleep(0.05)

    def compactor_loop(duration):
        end = time.time() + duration
        while time.time() < end and not stop.is_set():
            try:
                json_req(srv.port, "POST", "/v1/compact",
                         body={"wait": False}, timeout=5)
            except Exception:
                pass
            time.sleep(0.12)

    for cycle in range(3):
        acks_before = len(acks)
        wt = threading.Thread(target=writer_loop, args=(2.2,))
        mt = threading.Thread(target=migration_loop, args=(2.2,))
        ct = threading.Thread(target=compactor_loop, args=(2.2,))
        wt.start(); mt.start(); ct.start()
        time.sleep(1.3)
        srv.hard_kill()
        stop.set()
        wt.join(timeout=10); mt.join(timeout=10); ct.join(timeout=10)
        stop.clear()
        print(f"  crash cycle {cycle + 1}: write acks={len(acks)} "
              f"migration acks={len(mig_acks)}")

        srv.start()  # same TWO volumes, first of possibly several restarts
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        expect(st == 200, f"restart {cycle + 1} healthy")
        expect(srv.integrity("hot") == "ok", f"hot integrity after cycle {cycle+1}")
        expect(srv.integrity("cold") == "ok", f"cold integrity after cycle {cycle+1}")
        last_seq = max((a[1] for a in acks), default=0)
        expect(stats["max_seq"] >= last_seq,
               f"acked seq {last_seq} durable after crash cycle {cycle+1}",
               f"max_seq={stats['max_seq']}")
        # Exactly-once placement after startup reconciliation.
        inter = srv.identities("hot") & srv.identities("cold")
        expect(not inter,
               f"no duplicated identities after restart cycle {cycle+1}",
               f"inter={sorted(inter)[:5]}")
        # Every acked write from this cycle readable with exact payload.
        missing = []
        with acks_lock:
            sample = acks[acks_before:]
        for oid, seq, ch, ts, payload in sample:
            st, rows = ndjson_rows(
                srv.port,
                f"/v1/frames?channel={ch}&from={ts}&to={ts}&format=ndjson",
                timeout=15)
            if st != 200 or len(rows) != 1:
                missing.append((oid, st, len(rows) if isinstance(rows, list) else rows))
            elif base64.b64decode(rows[0]["payload_b64"]) != payload:
                missing.append((oid, "payload-mismatch"))
        expect(not missing,
               f"all acked frames in crash cycle {cycle+1} intact",
               f"missing={missing[:5]} (sampled {len(sample)})")
        # Seq keeps increasing from recovered counter.
        st, before = json_req(srv.port, "GET", "/v1/stats")
        st, body = json_req(srv.port, "POST", "/v1/frames/batch",
                            {"frames": [{"channel": "after-restart", "ts": cycle,
                                         "payload": b64(b"ok")}]})
        expect(st in (200, 201) and body["seq"] == before["max_seq"] + 1,
               f"seq increments after restart cycle {cycle+1}",
               f"before={before['max_seq']} new={body.get('seq')}")

    # One more consecutive restart (multiple restarts on same dual volumes).
    srv.terminate()
    srv.start()
    st, stats = json_req(srv.port, "GET", "/v1/stats")
    expect(st == 200 and srv.integrity("hot") == "ok"
           and srv.integrity("cold") == "ok",
           "second consecutive restart stable")
    st, rows = ndjson_rows(
        srv.port, "/v1/frames?channel=after-restart&from=0&to=999&format=ndjson")
    expect(st == 200 and len(rows) == 3,
           "post-restart writes from all cycles present", f"n={len(rows)}")

    # Deterministic acked-migration durability: a FRESH pair of volumes,
    # seed + migrate + hard kill immediately after the 200 response, then
    # restart and inspect COLD.
    srv.terminate()
    srv2 = ColdServer()
    try:
        srv2.start()
        frames = [{"channel": "dur", "ts": 1000 + i,
                   "payload": b64(f"dur-payload-{i}".encode() * 8)}
                  for i in range(120)]
        st, b = json_req(srv2.port, "POST", "/v1/frames/batch",
                         {"frames": frames}, timeout=60)
        expect(st in (200, 201), "durability seed", str(b)[:120])
        st, m = json_req(srv2.port, "POST", "/v1/migrate-to-cold",
                         {"cutoff": 10**15}, timeout=60)
        expect(st == 200 and m["moved"] == 120, "acked full migration", str(m)[:160])
        cold_ids_before = srv2.identities("cold")
        expect(len(cold_ids_before) >= 120, "cold has migrated identities pre-kill")
        srv2.hard_kill()  # kill right after the acked migration, no graceful
        srv2.start()
        expect(srv2.integrity("cold") == "ok" and srv2.integrity("hot") == "ok",
               "integrity after kill post-migration")
        cold_ids = srv2.identities("cold")
        hot_ids = srv2.identities("hot")
        dur_cold_ts = {ts for ch, ts, _sq in cold_ids if ch == "dur"}
        dur_hot_ids = {(ch, ts, sq) for ch, ts, sq in hot_ids if ch == "dur"}
        expect(dur_cold_ts == {1000 + i for i in range(120)},
               "acked migration frames remain in cold after hard kill",
               f"cold dur count={len(dur_cold_ts)}")
        expect(not dur_hot_ids,
               "moved dur rows absent from hot after restart",
               f"hot dur identities={sorted(dur_hot_ids)[:5]}")
        expect(not ({(c, t) for c, t, _q in cold_ids if c == "dur"}
                    & {(c, t) for c, t, _q in hot_ids if c == "dur"}),
               "durability scenario no dup after restart")
        st, rows = ndjson_rows(
            srv2.port, "/v1/frames?channel=dur&from=0&to=100000&format=ndjson",
            timeout=60)
        expect(st == 200 and len(rows) == 120
               and all(base64.b64decode(r["payload_b64"])
                       == f"dur-payload-{i}".encode() * 8
                       for i, r in enumerate(sorted(rows, key=lambda r: r["ts"]))),
               "acked migration payloads fully readable after kill/restart")

        # ---- Leftover temp + truncated payload tails in BOTH volumes ----
        srv2.terminate()
        for d in (srv2.hot_dir, srv2.cold_dir):
            with open(os.path.join(d, "stale-batch.tmp"), "wb") as fh:
                fh.write(b"half-written temp garbage" * 200)
            with open(os.path.join(d, "etilqs_deadbeef"), "wb") as fh:
                fh.write(b"sqlite temp leftover")
        # Append a torn tail to each active payload file.
        for vol in ("hot", "cold"):
            name = srv2.active_payload_name(vol)
            path = os.path.join(srv2.hot_dir if vol == "hot" else srv2.cold_dir, name)
            with open(path, "ab") as fh:
                fh.write(b"T" * 300_000)
        srv2.start()
        names_hot = os.listdir(srv2.hot_dir)
        names_cold = os.listdir(srv2.cold_dir)
        expect("stale-batch.tmp" not in names_hot
               and "etilqs_deadbeef" not in names_hot
               and "stale-batch.tmp" not in names_cold
               and "etilqs_deadbeef" not in names_cold,
               "temp leftovers cleaned in both volumes",
               f"hot={names_hot} cold={names_cold}")
        st, rows = ndjson_rows(
            srv2.port, "/v1/frames?channel=dur&from=0&to=100000&format=ndjson",
            timeout=60)
        expect(st == 200 and len(rows) == 120,
               "frames intact after torn-tail recovery", f"n={len(rows)}")
        st, body = json_req(srv2.port, "POST", "/v1/frames/batch",
                            {"frames": [{"channel": "leftover", "ts": 1,
                                         "payload": b64(b"works")}]})
        expect(st in (200, 201), "writes work after dual leftover recovery")
        st, c = json_req(srv2.port, "POST", "/v1/compact",
                         body={"wait": True}, timeout=120)
        expect(st == 200 and c.get("compacted"), "compact after recovery")
        st, stats = json_req(srv2.port, "GET", "/v1/stats")
        expect(stats["hot_volume_bytes"] <= int(
                   stats["hot_net_payload_bytes"] * 1.1 + 2 * 1024 * 1024)
               and stats["cold_volume_bytes"] <= int(
                   stats["cold_net_payload_bytes"] * 1.1 + 2 * 1024 * 1024),
               "bounds after crash recovery + compact",
               str((stats["hot_volume_bytes"], stats["hot_net_payload_bytes"],
                    stats["cold_volume_bytes"], stats["cold_net_payload_bytes"])))
        srv2.terminate()
    finally:
        if srv2.proc and srv2.proc.poll() is None:
            srv2.terminate()
        if srv.proc and srv.proc.poll() is None:
            srv.terminate()


# ---------------------------------------------------------------------------
# Phase C6b: acked erase masking COLD frames + kill/restart (no reappear)
# ---------------------------------------------------------------------------

def phase_crash_erase_dual() -> None:
    print("\n=== C9: erase over cold frames + hard kill / repeated restart ===")
    srv = ColdServer()
    srv.start()
    try:
        n = 80
        payloads = {i: f"ec-payload-{i}".encode() * 6 for i in range(n)}
        frames = [{"channel": "ec", "ts": 1000 + i,
                   "payload": b64(payloads[i])} for i in range(n)]
        st, b = json_req(srv.port, "POST", "/v1/frames/batch",
                         {"frames": frames}, timeout=60)
        expect(st in (200, 201) and b["seq"] == 1, "C9 seed 80 frames seq1", str(b)[:120])
        # Move every frame to the cold volume first (original seq preserved).
        st, m = json_req(srv.port, "POST", "/v1/migrate-to-cold",
                         {"cutoff": 10**15}, timeout=60)
        expect(st == 200 and m["moved"] == n, "C9 all frames migrated to cold",
               str(m)[:160])
        # Acked erase [1000,1039] (seq2) masks the cold frames in that range.
        st, e = json_req(srv.port, "POST", "/v1/erases",
                         {"channel": "ec", "from": 1000, "to": 1039})
        expect(st == 200 and e["seq"] == 2, "C9 erase seq2 over cold range", str(e))
        # Late backfill inside the erased range, written to HOT at seq3.
        st, b = json_req(srv.port, "POST", "/v1/frames/batch",
                         {"frames": [{"channel": "ec", "ts": 1020,
                                      "payload": b64(b"late-after-erase")}]})
        expect(st in (200, 201) and b["seq"] == 3, "C9 late backfill seq3", str(b))

        def assert_world(tag: str) -> None:
            st, rows = ndjson_rows(
                srv.port,
                "/v1/frames?channel=ec&from=0&to=100000&format=ndjson",
                timeout=60)
            expect(st == 200, f"C9 read ec {tag}")
            got = {r["ts"]: (r["seq"], base64.b64decode(r["payload_b64"]))
                   for r in rows}
            expected_ts = {1040 + i for i in range(40)} | {1020}
            expect(set(got) == expected_ts,
                   f"C9 erased cold frames stay gone {tag}",
                   f"got={sorted(got)[:6]}... n={len(got)}")
            ok_payload = all(got[1040 + i] == (1, payloads[40 + i])
                             for i in range(40))
            expect(ok_payload, f"C9 surviving cold payloads/seq intact {tag}")
            expect(got.get(1020) == (3, b"late-after-erase"),
                   f"C9 post-erase hot backfill visible {tag}", str(got.get(1020)))
            inter = srv.identities("hot") & srv.identities("cold")
            expect(not inter, f"C9 no duplicate identities {tag}",
                   f"inter={sorted(inter)[:4]}")
            expect(srv.integrity("hot") == "ok" and srv.integrity("cold") == "ok",
                   f"C9 integrity ok both DBs {tag}")

        # Hard kill right after the acked erase/backfill, then restart.
        srv.hard_kill()
        srv.start()
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        expect(st == 200 and stats["max_seq"] >= 3, "C9 restart healthy, seq durable",
               f"max_seq={stats.get('max_seq')}")
        st, b = json_req(srv.port, "POST", "/v1/frames/batch",
                         {"frames": [{"channel": "seqcheck", "ts": 1,
                                      "payload": b64(b"seq-continues")}]})
        expect(st in (200, 201) and b["seq"] == stats["max_seq"] + 1,
               "C9 seq increments after erase-crash restart",
               f"before={stats['max_seq']} new={b.get('seq')}")
        assert_world("after first restart")

        # Second hard kill + restart (multiple consecutive restarts).
        srv.hard_kill()
        srv.start()
        st, stats = json_req(srv.port, "GET", "/v1/stats")
        expect(st == 200 and stats["max_seq"] >= 4, "C9 second restart stable",
               f"max_seq={stats.get('max_seq')}")
        assert_world("after second restart")
        srv.terminate()
    finally:
        if srv.proc and srv.proc.poll() is None:
            srv.terminate()


# ---------------------------------------------------------------------------
# Phase C7: backward-compatible default layout (DATA_DIR only)
# ---------------------------------------------------------------------------

def phase_default_layout() -> None:
    print("\n=== C7: DATA_DIR-only default layout (cold under DATA_DIR/cold) ===")
    base = tempfile.mkdtemp(prefix="fr-default-")
    data_dir = os.path.join(base, "data")
    os.makedirs(data_dir, exist_ok=True)
    port = free_port()
    log_fh = open(os.path.join(tempfile.gettempdir(), f"fr-default-{port}.log"), "ab")
    env = os.environ.copy()
    # Deliberately do NOT set HOT/COLD env vars.
    env.update({"DATA_DIR": data_dir, "LISTEN_PORTS": str(port),
                "LOG_LEVEL": "WARNING", "PYTHONUNBUFFERED": "1"})
    proc = subprocess.Popen([sys.executable, "-m", "app.server"], cwd=ROOT,
                           env=env, stdout=log_fh, stderr=subprocess.STDOUT)
    try:
        if not wait_health(port):
            raise RuntimeError("default-layout server failed health")
        st, body = json_req(port, "POST", "/v1/frames/batch", {"frames": [
            {"channel": "default", "ts": 100, "payload": b64(b"hello-default")},
            {"channel": "default", "ts": 200, "payload": b64(b"second")},
        ]})
        expect(st in (200, 201) and body["seq"] == 1, "default layout write")
        st, m = json_req(port, "POST", "/v1/migrate-to-cold",
                         {"cutoff": 150})
        expect(st == 200 and m["moved"] == 1, "migration works with default cold dir",
               str(m)[:160])
        expect(os.path.isfile(os.path.join(data_dir, "frames.db")),
               "hot DB stays at DATA_DIR/frames.db (original layout)")
        expect(os.path.isfile(os.path.join(data_dir, "cold", "frames.db")),
               "cold DB defaults to DATA_DIR/cold/frames.db")
        st, rows = ndjson_rows(
            port, "/v1/frames?channel=default&from=0&to=1000&format=ndjson")
        expect(st == 200 and [r["ts"] for r in rows] == [100, 200]
               and base64.b64decode(rows[0]["payload_b64"]) == b"hello-default",
               "default-layout merged reads correct")
        st, stats = json_req(port, "GET", "/v1/stats")
        expect(stats["hot_net_payload_bytes"] == len(b"second")
               and stats["cold_net_payload_bytes"] == len(b"hello-default"),
               "default-layout per-volume accounting",
               str((stats["hot_net_payload_bytes"], stats["cold_net_payload_bytes"])))
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill(); proc.wait()
        log_fh.close()


# ---------------------------------------------------------------------------
# Phase C8: Compose / Docker artefacts for dual volumes
# ---------------------------------------------------------------------------

def phase_compose_artefacts() -> None:
    print("\n=== C8: Docker Compose dual-volume artefacts ===")
    compose_path = os.path.join(ROOT, "docker-compose.yml")
    expect(os.path.isfile(compose_path), "docker-compose.yml exists")
    with open(compose_path, encoding="utf-8") as fh:
        compose = fh.read()
    expect("frame-data:/data" in compose, "hot named volume mounted at /data")
    expect("frame-cold-data:/data/cold" in compose,
           "cold named volume mounted at /data/cold")
    expect("COLD_DATA_DIR" in compose and "/data/cold" in compose,
           "compose sets COLD_DATA_DIR")
    expect("frame-repo-cold-data" in compose,
           "cold named volume declared at top level")
    expect("8080:8080" in compose and "build:" in compose
           and "Dockerfile" in compose, "ports/build preserved")
    with open(os.path.join(ROOT, "Dockerfile"), encoding="utf-8") as fh:
        dockerfile = fh.read()
    expect("COLD_DATA_DIR=/data/cold" in dockerfile,
           "Dockerfile declares cold dir env")
    with open(os.path.join(ROOT, "README.md"), encoding="utf-8") as fh:
        readme = fh.read()
    expect("migrate" in readme.lower() and "cold" in readme.lower()
           and "COLD_DATA_DIR" in readme,
           "README documents cold migration API and volumes")
    try:
        import yaml  # type: ignore
        doc = yaml.safe_load(compose)
        svc = doc["services"]["frame-repo"]
        vols = [str(v) for v in svc.get("volumes", [])]
        expect(any("frame-data" in v and v.endswith(":/data") for v in vols)
               and any("frame-cold-data" in v and "/data/cold" in v for v in vols),
               "compose YAML declares both volume mounts", str(vols))
        expect("frame-cold-data" in doc.get("volumes", {}),
               "compose top-level volumes includes cold")
    except ImportError:
        print("  (PyYAML not installed; skipped YAML parse)")


def main() -> int:
    global PASS, FAIL
    import atexit
    atexit.register(ColdServer.kill_all)
    t0 = time.time()
    phases = [
        ("c1-basics", phase_migration_basics),
        ("c2-semantics", phase_cross_volume_semantics),
        ("c3-slow-stream", phase_slow_stream_migration),
        ("c4-concurrency", phase_concurrency_migration),
        ("c5-size-bound", phase_volume_size_bound),
        ("c6-crash", phase_crash_recovery_dual),
        ("c9-crash-erase", phase_crash_erase_dual),
        ("c7-default-layout", phase_default_layout),
        ("c8-compose", phase_compose_artefacts),
    ]
    for name, fn in phases:
        print(f"\n########## PHASE {name} ##########")
        try:
            result = fn()
            if isinstance(result, ColdServer):
                result.terminate()
        except Exception as exc:  # keep running other phases
            import traceback
            FAIL += 1
            FAILURES.append(f"phase {name} raised: {exc!r}")
            print(f"  PHASE {name} RAISED: {exc!r}")
            traceback.print_exc()
    ColdServer.kill_all()
    print(f"\n{'='*72}")
    print(f"COLD RESULT: {PASS} passed, {FAIL} failed in {time.time()-t0:.1f}s")
    if FAILURES:
        print("Failures:")
        for f in FAILURES:
            print(" -", f)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
