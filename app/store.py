"""Sampling-frame repository storage engine.

Architecture
------------

* SQLite (WAL, ``synchronous=FULL``) is the transactional metadata/query
  engine.  The ``frame`` table is a WITHOUT ROWID cluster on
  ``(channel, ts, seq)``; it holds channel, microsecond timestamp, the mutation
  sequence and a pointer ``(pgen, poff, plen)`` into a contiguous payload
  file.  Payload bytes themselves live in append-only generation files
  (``payload.dat`` for generation 0, ``payload-g<N>.dat`` after compaction).
  This keeps the compacted volume free of SQLite overflow-page geometry
  waste: after compaction the active payload file is exactly the sum of the
  live payload lengths (= effective net payload).
* Every accepted mutation (one whole batch or one erase interval) gets one
  monotonic seq inside the same SQLite transaction that records its rows;
  the seq counter persists in ``meta`` and never reuses after restart.
* Visibility at commit point ``S`` implements the task rules: latest write
  ``seq <= S`` per ``(channel, ts)`` wins; an erase ``e`` on the closed
  interval masks a winning frame when ``w <= e <= S``.  Frames written after
  the erase (``w > e``) stay visible (late backfill).
* Reads are ordered primary-key range scans with one row fetched at a time;
  payload bytes are read with bounded ``pread`` calls (max 256 KiB each).
* Compaction is anchored at ``H``: GC drops superseded / masked rows and
  incorporated erases (seq <= H), then rewrites every surviving payload into
  a fresh generation file and remaps pointers in one SQLite transaction.
  Crash leftovers (orphan generation files, torn payload tails, ``*.tmp``)
  are recovered on startup.  The destructive cycle runs under the gate when
  no snapshots/streams are open; mutations are serialized by a write lock.
"""

from __future__ import annotations

import logging
import os
import re
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Iterator, Optional

log = logging.getLogger("framerepo.store")

PAYLOAD_MIN_BYTES = 1
PAYLOAD_MAX_BYTES = 256 * 1024  # 256 KiB
CHANNEL_MAX_LEN = 512
TS_MIN = -(1 << 63)
TS_MAX = (1 << 63) - 1

PAYLOAD_FILE_GEN0 = "payload.dat"
PAYLOAD_GEN_RE = re.compile(r"^payload-g(\d+)\.dat$")

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
INSERT OR IGNORE INTO meta(key, value) VALUES ('next_seq', 0);

CREATE TABLE IF NOT EXISTS kv (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
INSERT OR IGNORE INTO kv(key, value) VALUES ('payload_gen', '0');

CREATE TABLE IF NOT EXISTS frame (
    channel TEXT NOT NULL,
    ts      INTEGER NOT NULL,
    seq     INTEGER NOT NULL,
    pgen    INTEGER NOT NULL DEFAULT 0,
    poff    INTEGER NOT NULL,
    plen    INTEGER NOT NULL,
    PRIMARY KEY (channel, ts, seq)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS erase (
    seq     INTEGER PRIMARY KEY,
    channel TEXT NOT NULL,
    t0      INTEGER NOT NULL,
    t1      INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_erase_channel_range
    ON erase(channel, t0, t1);
"""

# Ordered streaming read at commit point S.  The outer scan is a primary-key
# range scan (channel equality + ts range) yielding (ts ASC, seq ASC); the
# correlated MAX picks the newest batch version at or before S and the
# correlated erase predicate applies the masking rule.  Payload bytes are
# fetched separately from the generation file via (pgen, poff, plen).
READ_SQL = """
SELECT f.channel AS channel,
       f.ts      AS ts,
       f.seq     AS seq,
       f.pgen    AS pgen,
       f.poff    AS poff,
       f.plen    AS plen
FROM frame f
WHERE f.channel = ?
  AND f.ts BETWEEN ? AND ?
  AND f.seq <= ?
  AND f.seq = (
        SELECT MAX(f2.seq)
        FROM frame f2
        WHERE f2.channel = f.channel
          AND f2.ts = f.ts
          AND f2.seq <= ?
  )
  AND NOT EXISTS (
        SELECT 1
        FROM erase e
        WHERE e.channel = f.channel
          AND e.t0 <= f.ts
          AND f.ts <= e.t1
          AND e.seq >= f.seq
          AND e.seq <= ?
  )
ORDER BY f.ts ASC
"""

# Effective net payload at the current head (sum of live payload lengths of
# the winning visible frame per key).
NET_PAYLOAD_SQL = """
SELECT COALESCE(SUM(w.plen), 0)
FROM (
    SELECT f.plen AS plen
    FROM frame f
    WHERE f.seq = (
          SELECT MAX(f2.seq)
          FROM frame f2
          WHERE f2.channel = f.channel AND f2.ts = f.ts
    )
      AND NOT EXISTS (
            SELECT 1
            FROM erase e
            WHERE e.channel = f.channel
              AND e.t0 <= f.ts
              AND f.ts <= e.t1
              AND e.seq >= f.seq
      )
) w
"""

# Cross-volume merged read for the COLD connection (cold is the main database;
# the HOT database -- which owns the erase table and the global seq counter --
# is ATTACHed as ``hotv``).  The local winner per key is computed inside the
# cold volume; DualFrameStore.iter_frames then merge-sorts the hot and cold
# ordered streams and keeps the globally larger seq per (channel, ts).
COLD_READ_SQL = """
SELECT f.channel AS channel,
       f.ts      AS ts,
       f.seq     AS seq,
       f.pgen    AS pgen,
       f.poff    AS poff,
       f.plen    AS plen
FROM frame f
WHERE f.channel = ?
  AND f.ts BETWEEN ? AND ?
  AND f.seq <= ?
  AND f.seq = (
        SELECT MAX(f2.seq)
        FROM frame f2
        WHERE f2.channel = f.channel
          AND f2.ts = f.ts
          AND f2.seq <= ?
  )
  AND NOT EXISTS (
        SELECT 1
        FROM hotv.erase e
        WHERE e.channel = f.channel
          AND e.t0 <= f.ts
          AND f.ts <= e.t1
          AND e.seq >= f.seq
          AND e.seq <= ?
  )
ORDER BY f.ts ASC
"""

# Effective-frame selection for a hot -> cold migration sweep at the current
# head.  Only the GLOBAL winning version per (channel, ts) that currently
# resides in the hot volume and is not erased is selected; the global winner
# subquery unions both volumes so an already-cold winner is never re-moved.
MIGRATE_SELECT_SQL = """
SELECT h.channel AS channel,
       h.ts      AS ts,
       h.seq     AS seq,
       h.pgen    AS pgen,
       h.poff    AS poff,
       h.plen    AS plen
FROM frame h
WHERE h.ts <= ?
{channel_clause}
  AND h.seq = (
        SELECT MAX(seq)
        FROM (
            SELECT seq FROM frame
             WHERE channel = h.channel AND ts = h.ts
            UNION ALL
            SELECT seq FROM cold.frame
             WHERE channel = h.channel AND ts = h.ts
        )
  )
  AND NOT EXISTS (
        SELECT 1
        FROM erase e
        WHERE e.channel = h.channel
          AND e.t0 <= h.ts
          AND h.ts <= e.t1
          AND e.seq >= h.seq
  )
ORDER BY h.channel ASC, h.ts ASC
"""

# Effective net payload attributed to the volume that owns the winning
# version at commit point S.  The extra NOT EXISTS against the opposite
# volume's identical-seq row only matters in the short overlap window of a
# chunked move (cold committed, hot delete pending): it prevents double
# counting the same identity; startup reconciliation removes the overlap.
NET_BY_VOLUME_SQL = """
SELECT vol,
       COALESCE(SUM(plen), 0) AS net,
       COALESCE(SUM(cnt), 0)   AS frames
FROM (
    SELECT f.plen AS plen, 1 AS cnt, 'hot' AS vol
    FROM frame f
    WHERE f.seq = (
          SELECT MAX(x.seq) FROM (
                SELECT seq FROM frame x
                 WHERE x.channel = f.channel AND x.ts = f.ts AND x.seq <= ?
                UNION ALL
                SELECT seq FROM cold.frame x
                 WHERE x.channel = f.channel AND x.ts = f.ts AND x.seq <= ?
          ) x)
      AND NOT EXISTS (
            SELECT 1 FROM erase e
            WHERE e.channel = f.channel AND e.t0 <= f.ts AND f.ts <= e.t1
              AND e.seq >= f.seq AND e.seq <= ?)
      AND NOT EXISTS (
            SELECT 1 FROM cold.frame c
            WHERE c.channel = f.channel AND c.ts = f.ts AND c.seq = f.seq)
    UNION ALL
    SELECT f.plen AS plen, 1 AS cnt, 'cold' AS vol
    FROM cold.frame f
    WHERE f.seq = (
          SELECT MAX(x.seq) FROM (
                SELECT seq FROM frame x
                 WHERE x.channel = f.channel AND x.ts = f.ts AND x.seq <= ?
                UNION ALL
                SELECT seq FROM cold.frame x
                 WHERE x.channel = f.channel AND x.ts = f.ts AND x.seq <= ?
          ) x)
      AND NOT EXISTS (
            SELECT 1 FROM erase e
            WHERE e.channel = f.channel AND e.t0 <= f.ts AND f.ts <= e.t1
              AND e.seq >= f.seq AND e.seq <= ?)
)
GROUP BY vol
"""

MIGRATE_CHUNK_ROWS = 256
MIGRATE_CHUNK_BYTES = 4 * 1024 * 1024  # ~4 MiB of payload per metadata chunk


class ApiError(Exception):
    """An HTTP-facing validation / state error."""

    def __init__(self, status: int, code: str, message: str,
                 details: Optional[dict] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}


class Gate:
    """Coordinates streaming readers/snapshots with destructive compaction."""

    def __init__(self) -> None:
        self._cv = threading.Condition(threading.Lock())
        self._readers = 0
        self._writer = False
        self._open_snapshots = 0
        self._active_streams = 0
        # Optional callback invoked when the last snapshot/stream releases the
        # gate; used to re-trigger compaction after a gate_busy cycle.
        self.on_clear = None

    def _notify_clear_locked(self) -> None:
        if self._open_snapshots == 0 and self._active_streams == 0 \
                and self.on_clear is not None:
            try:
                self.on_clear()
            except Exception:
                log.exception("gate on_clear callback failed")

    @contextmanager
    def read_guard(self) -> Iterator[None]:
        with self._cv:
            while self._writer:
                self._cv.wait()
            self._readers += 1
            self._active_streams += 1
        try:
            yield
        finally:
            with self._cv:
                self._readers -= 1
                self._active_streams -= 1
                if self._readers == 0:
                    self._cv.notify_all()
                self._notify_clear_locked()

    def add_snapshot(self) -> None:
        with self._cv:
            self._open_snapshots += 1

    def remove_snapshot(self) -> None:
        with self._cv:
            if self._open_snapshots > 0:
                self._open_snapshots -= 1
            self._cv.notify_all()
            self._notify_clear_locked()

    def try_acquire_exclusive(self) -> bool:
        with self._cv:
            if self._writer or self._readers > 0 or self._open_snapshots > 0:
                return False
            self._writer = True
            return True

    def release_exclusive(self) -> None:
        with self._cv:
            self._writer = False
            self._cv.notify_all()

    def counts(self) -> dict:
        with self._cv:
            return {
                "snapshots_open": self._open_snapshots,
                "active_streams": self._active_streams,
                "readers": self._readers,
                "compaction_exclusive": self._writer,
            }


def payload_filename(gen: int) -> str:
    return PAYLOAD_FILE_GEN0 if gen == 0 else f"payload-g{gen}.dat"


def _pwrite_all(fd: int, data: bytes, offset: int) -> None:
    view = memoryview(data)
    written = 0
    while written < len(data):
        n = os.pwrite(fd, view[written:], offset + written)
        if n <= 0:
            raise OSError("short pwrite")
        written += n


def _pread_all(fd: int, length: int, offset: int) -> bytes:
    chunks = []
    remaining = length
    pos = offset
    while remaining > 0:
        chunk = os.pread(fd, remaining, pos)
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
        pos += len(chunk)
    return b"".join(chunks)


class FrameStore:
    def __init__(self, data_dir: str):
        self.data_dir = os.path.abspath(data_dir)
        self.db_path = os.path.join(self.data_dir, "frames.db")
        self.gate = Gate()
        # Serializes mutations and the compaction payload switch.  Reads do
        # not take it (SQLite WAL + immutable generation files).
        self._write_lock = threading.Lock()
        self._payload_gen = 0
        self._payload_path = os.path.join(self.data_dir,
                                          payload_filename(0))
        self._payload_fd: Optional[int] = None
        self._opened = False

    # ------------------------------------------------------------------ open
    def open(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        self._cleanup_temp_files()
        conn = self._connect()
        try:
            mode = conn.execute("PRAGMA journal_mode=WAL").fetchone()
            log.info("SQLite journal mode: %s", mode[0] if mode else "?")
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("PRAGMA busy_timeout=20000")
            conn.execute("PRAGMA wal_autocheckpoint=1000")
            conn.execute("PRAGMA temp_store=FILE")
            conn.execute("PRAGMA cache_size=-2048")  # ~2 MiB per connection
            conn.execute("PRAGMA mmap_size=0")
            conn.executescript(SCHEMA)
            conn.commit()
            self._recover_payload_generations(conn)
            row = conn.execute(
                "SELECT value FROM kv WHERE key='payload_gen'").fetchone()
            self._payload_gen = int(row[0]) if row else 0
            self._payload_path = os.path.join(
                self.data_dir, payload_filename(self._payload_gen))
            try:
                ok = conn.execute("PRAGMA quick_check").fetchone()
                if ok and ok[0] != "ok":
                    log.error("SQLite quick_check reported: %s", ok[0])
            except sqlite3.DatabaseError as exc:  # pragma: no cover
                log.error("quick_check failed: %s", exc)
        finally:
            conn.close()

        self._payload_fd = os.open(
            self._payload_path, os.O_RDWR | os.O_CREAT, 0o644)
        self._opened = True
        log.info("frame store ready: %s (payload gen %s)",
                 self.db_path, self._payload_gen)

    def close(self) -> None:
        if not self._opened:
            return
        try:
            self.checkpoint_truncate()
        except Exception:
            log.exception("final checkpoint failed")
        if self._payload_fd is not None:
            try:
                os.close(self._payload_fd)
            except OSError:
                pass
            self._payload_fd = None
        self._opened = False

    def _cleanup_temp_files(self) -> None:
        """Remove generic temp leftovers from a killed writer/compactor."""
        try:
            names = os.listdir(self.data_dir)
        except FileNotFoundError:
            return
        for name in names:
            if name.endswith(".tmp") or name.endswith(".vacuum") or \
                    name.startswith("etilqs_"):
                path = os.path.join(self.data_dir, name)
                try:
                    if os.path.isfile(path) or os.path.islink(path):
                        os.unlink(path)
                        log.info("removed leftover temp file %s", name)
                except OSError as exc:
                    log.warning("could not remove leftover %s: %s",
                                name, exc)

    def _recover_payload_generations(self, conn: sqlite3.Connection) -> None:
        """Truncate a torn tail of the active payload file and drop orphan
        generation files left by a compaction killed between copy and switch.
        """
        try:
            row = conn.execute(
                "SELECT value FROM kv WHERE key='payload_gen'").fetchone()
            active_gen = int(row[0]) if row else 0
        except sqlite3.Error:
            active_gen = 0
        active_name = payload_filename(active_gen)
        active_path = os.path.join(self.data_dir, active_name)

        if os.path.isfile(active_path):
            try:
                max_end = conn.execute(
                    "SELECT COALESCE(MAX(poff + plen), 0) "
                    "FROM frame WHERE pgen = ?", (active_gen,)).fetchone()[0]
                size = os.path.getsize(active_path)
                if size > int(max_end):
                    with open(active_path, "r+b") as fh:
                        fh.truncate(int(max_end))
                        fh.flush()
                        os.fsync(fh.fileno())
                    log.warning("truncated %s torn payload tail %s -> %s",
                                active_name, size, max_end)
            except OSError as exc:
                log.warning("payload tail recovery failed: %s", exc)

        try:
            names = os.listdir(self.data_dir)
        except FileNotFoundError:
            return
        for name in names:
            if name == PAYLOAD_FILE_GEN0 or PAYLOAD_GEN_RE.match(name):
                if name == active_name:
                    continue
                path = os.path.join(self.data_dir, name)
                try:
                    if os.path.isfile(path):
                        os.unlink(path)
                        log.info("removed orphan payload generation %s", name)
                except OSError as exc:
                    log.warning("could not remove orphan %s: %s", name, exc)
        self._fsync_dir()

    def _fsync_dir(self) -> None:
        try:
            fd = os.open(self.data_dir, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            pass

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path, timeout=30.0, isolation_level=None,
            check_same_thread=True)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA temp_store=FILE")
        conn.execute("PRAGMA cache_size=-2048")
        conn.execute("PRAGMA mmap_size=0")
        return conn

    # ------------------------------------------------------------- mutations
    def _append_payloads_locked(
            self, payloads: list[bytes]) -> list[tuple[int, int, int]]:
        """Append payload bytes to the active generation file.

        Caller holds ``_write_lock``.  Returns ``(offset, length, gen)`` per
        payload.  The file is fsync'd before the SQLite transaction commits.
        """
        assert self._payload_fd is not None
        gen = self._payload_gen
        offset = os.fstat(self._payload_fd).st_size
        refs: list[tuple[int, int, int]] = []
        for payload in payloads:
            _pwrite_all(self._payload_fd, payload, offset)
            refs.append((offset, len(payload), gen))
            offset += len(payload)
        os.fsync(self._payload_fd)
        return refs

    def write_batch(self, frames: list[tuple[str, int, bytes]]) -> int:
        """Persist one validated batch atomically; return its seq."""
        with self._write_lock:
            refs = self._append_payloads_locked(
                [payload for _ch, _ts, payload in frames])
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                seq = self._next_seq_locked(conn) + 1
                conn.execute("UPDATE meta SET value = ? WHERE key = 'next_seq'",
                             (seq,))
                conn.executemany(
                    "INSERT INTO frame(channel, ts, seq, pgen, poff, plen) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    [(ch, ts, seq, gen, poff, plen)
                     for (ch, ts, _payload), (poff, plen, gen)
                     in zip(frames, refs)])
                conn.execute("COMMIT")
                return seq
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            finally:
                conn.close()

    def erase_interval(self, channel: str, t0: int, t1: int) -> int:
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                seq = self._next_seq_locked(conn) + 1
                conn.execute("UPDATE meta SET value = ? WHERE key = 'next_seq'",
                             (seq,))
                conn.execute(
                    "INSERT INTO erase(seq, channel, t0, t1) "
                    "VALUES (?, ?, ?, ?)",
                    (seq, channel, t0, t1))
                conn.execute("COMMIT")
                return seq
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            finally:
                conn.close()

    @staticmethod
    def _next_seq_locked(conn: sqlite3.Connection) -> int:
        row = conn.execute(
            "SELECT value FROM meta WHERE key = 'next_seq'").fetchone()
        return int(row[0]) if row else 0

    def max_seq(self) -> int:
        conn = self._connect()
        try:
            return self._next_seq_locked(conn)
        finally:
            conn.close()

    def _payload_fd_for(self, gen: int, cache: dict[int, int]) -> int:
        if gen not in cache:
            path = os.path.join(self.data_dir, payload_filename(gen))
            cache[gen] = os.open(path, os.O_RDONLY)
        return cache[gen]

    # ----------------------------------------------------------------- reads
    def iter_frames(self, channel: str, t0: int, t1: int,
                    seq: int) -> Iterator[tuple[str, int, int, bytes]]:
        """Yield visible frames in time order; one payload in memory at a
        time.  The caller holds ``gate.read_guard()`` for the iteration.
        """
        conn = self._connect()
        cur = None
        payload_fds: dict[int, int] = {}
        try:
            cur = conn.execute(READ_SQL, (channel, t0, t1, seq, seq, seq))
            for row in cur:
                fd = self._payload_fd_for(int(row["pgen"]), payload_fds)
                payload = _pread_all(fd, int(row["plen"]), int(row["poff"]))
                yield (row["channel"], int(row["ts"]), int(row["seq"]),
                       payload)
        finally:
            if cur is not None:
                try:
                    cur.close()
                except sqlite3.Error:
                    pass
            conn.close()
            for fd in payload_fds.values():
                try:
                    os.close(fd)
                except OSError:
                    pass

    # ---------------------------------------------------------------- stats
    def stats(self) -> dict:
        conn = self._connect()
        try:
            max_seq = self._next_seq_locked(conn)
            net = conn.execute(NET_PAYLOAD_SQL).fetchone()[0]
            db_size = self._file_size("frames.db")
            wal_size = self._file_size("frames.db-wal")
            shm_size = self._file_size("frames.db-shm")
        finally:
            conn.close()
        volume, parts = self.volume_bytes()
        return {
            "max_seq": max_seq,
            "net_payload_bytes": int(net or 0),
            "volume_bytes": volume,
            "db_bytes": db_size,
            "wal_bytes": wal_size,
            "shm_bytes": shm_size,
            "payload_generation": self._payload_gen,
            "data_dir": self.data_dir,
            "file_count": len(parts),
            "files": parts,
            **self.gate.counts(),
        }

    def _file_size(self, name: str) -> int:
        try:
            return os.stat(os.path.join(self.data_dir, name)).st_size
        except OSError:
            return 0

    def volume_bytes(self) -> tuple[int, dict[str, int]]:
        total = 0
        parts: dict[str, int] = {}
        try:
            with os.scandir(self.data_dir) as it:
                for entry in it:
                    try:
                        if entry.is_file(follow_symlinks=False):
                            size = entry.stat(follow_symlinks=False).st_size
                            total += size
                            parts[entry.name] = size
                    except OSError:
                        continue
        except FileNotFoundError:
            pass
        return total, parts

    # ----------------------------------------------------------- compaction
    def checkpoint_passive(self) -> None:
        conn = self._connect()
        try:
            conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        except sqlite3.Error as exc:
            log.warning("passive checkpoint failed: %s", exc)
        finally:
            conn.close()

    def checkpoint_truncate(self) -> None:
        conn = self._connect()
        try:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except sqlite3.Error as exc:
            log.warning("truncate checkpoint failed: %s", exc)
        finally:
            conn.close()

    def _gc_metadata(self, h: int) -> int:
        """Delete superseded / masked rows and incorporated erases at H.

        Returns the number of frame rows removed.
        """
        deleted = 0
        conn = self._connect()
        try:
            conn.execute("PRAGMA busy_timeout=60000")
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                DELETE FROM frame
                WHERE seq <= ?
                  AND EXISTS (
                        SELECT 1 FROM frame f2
                        WHERE f2.channel = frame.channel
                          AND f2.ts = frame.ts
                          AND f2.seq > frame.seq
                          AND f2.seq <= ?
                  )
                """,
                (h, h),
            )
            deleted += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            cur = conn.execute(
                """
                DELETE FROM frame
                WHERE seq <= ?
                  AND EXISTS (
                        SELECT 1 FROM erase e
                        WHERE e.channel = frame.channel
                          AND e.t0 <= frame.ts
                          AND frame.ts <= e.t1
                          AND e.seq >= frame.seq
                          AND e.seq <= ?
                  )
                """,
                (h, h),
            )
            deleted += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            conn.execute("DELETE FROM erase WHERE seq <= ?", (h,))
            conn.execute("COMMIT")
            return deleted
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def _rewrite_payloads(self) -> int:
        """Copy all surviving payloads into a fresh generation file and remap
        every row in one SQLite transaction.

        The frame scan runs on a separate read connection while a writer
        connection applies the per-row pointer updates; rows are processed one
        at a time so Python memory stays bounded by the largest payload
        (256 KiB), independent of repository size.  The new payload file is
        fsync'd before the metadata transaction commits.  Caller holds
        ``_write_lock`` and the gate exclusive token.  Returns the new gen.
        """
        # Pick a generation id not colliding with a crashed leftover file.
        try:
            existing = [0]
            for name in os.listdir(self.data_dir):
                m = PAYLOAD_GEN_RE.match(name)
                if m:
                    existing.append(int(m.group(1)))
            new_gen = max(self._payload_gen, max(existing)) + 1
        except FileNotFoundError:
            new_gen = self._payload_gen + 1

        new_name = payload_filename(new_gen)
        new_path = os.path.join(self.data_dir, new_name)
        wfd = os.open(new_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        rconn = self._connect()   # streaming scan (WAL reader)
        wconn = self._connect()   # remap transaction
        old_fds: dict[int, int] = {}
        try:
            wconn.execute("BEGIN IMMEDIATE")
            cur = rconn.execute(
                "SELECT channel, ts, seq, pgen, poff, plen "
                "FROM frame ORDER BY channel, ts, seq")
            new_offset = 0
            for row in cur:
                gen = int(row["pgen"])
                if gen not in old_fds:
                    old_fds[gen] = os.open(
                        os.path.join(self.data_dir,
                                     payload_filename(gen)), os.O_RDONLY)
                data = _pread_all(old_fds[gen], int(row["plen"]),
                                 int(row["poff"]))
                _pwrite_all(wfd, data, new_offset)
                wconn.execute(
                    "UPDATE frame SET poff = ?, pgen = ? "
                    "WHERE channel = ? AND ts = ? AND seq = ?",
                    (new_offset, new_gen, row["channel"],
                     int(row["ts"]), int(row["seq"])))
                new_offset += len(data)
            cur.close()
            os.fsync(wfd)
            wconn.execute(
                "INSERT INTO kv(key, value) VALUES('payload_gen', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (str(new_gen),))
            wconn.execute("COMMIT")
        except Exception:
            try:
                wconn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            try:
                os.unlink(new_path)
            except OSError:
                pass
            raise
        finally:
            try:
                os.close(wfd)
            except OSError:
                pass
            for fd in old_fds.values():
                try:
                    os.close(fd)
                except OSError:
                    pass
            rconn.close()
            wconn.close()

        # Switch the process-wide append descriptor to the new generation.
        old_gen = self._payload_gen
        old_path = self._payload_path
        if self._payload_fd is not None:
            try:
                os.close(self._payload_fd)
            except OSError:
                pass
        self._payload_gen = new_gen
        self._payload_path = new_path
        self._payload_fd = os.open(new_path, os.O_RDWR | os.O_CREAT, 0o644)

        # The previous generation file is now unreferenced.
        if old_path != new_path and os.path.exists(old_path):
            try:
                os.unlink(old_path)
                log.info("removed old payload generation %s",
                         os.path.basename(old_path))
            except OSError as exc:
                log.warning("could not remove old payload file: %s", exc)
        self._fsync_dir()
        return new_gen

    def compact_at(self, anchor: Optional[int] = None,
                   full: bool = False) -> dict:
        """Run one compaction cycle.

        Caller holds the cycle lock and the gate exclusive token.  Mutations
        are serialized via ``_write_lock`` for the whole rewrite so the anchor
        stays consistent.

        * ``full=True`` (explicit API request): always rewrite payloads into a
          fresh generation and VACUUM, giving the tightest possible volume.
        * Background cycles: only rewrite/VACUUM when GC actually removed
          rows (otherwise the append-only payload file already contains only
          referenced bytes and the metadata DB has no free pages).

        Returns ``{"anchor", "deleted", "rewrote", "vacuumed"}``.
        """
        with self._write_lock:
            h = self.max_seq() if anchor is None else anchor
            deleted = self._gc_metadata(h)
            need_reclaim = full or deleted > 0
            rewrote = False
            vacuumed = False
            if need_reclaim:
                self._rewrite_payloads()
                rewrote = True
                self.checkpoint_truncate()
                self._vacuum_with_retry()
                self.checkpoint_truncate()
                vacuumed = True
            else:
                self.checkpoint_passive()
            log.info(
                "compaction anchor=%s deleted=%s rewrote=%s vacuumed=%s "
                "gen=%s full=%s", h, deleted, rewrote, vacuumed,
                self._payload_gen, full)
            return {"anchor": h, "deleted": deleted, "rewrote": rewrote,
                    "vacuumed": vacuumed}

    def _vacuum_with_retry(self, attempts: int = 6) -> None:
        last_exc: Optional[Exception] = None
        for attempt in range(attempts):
            conn = self._connect()
            try:
                conn.execute("VACUUM")
                conn.close()
                return
            except sqlite3.OperationalError as exc:
                last_exc = exc
                conn.close()
                msg = str(exc).lower()
                if "locked" in msg or "busy" in msg:
                    time.sleep(0.25 * (attempt + 1))
                    continue
                raise
        if last_exc is not None:
            raise last_exc


def sql_quote_literal(value: str) -> str:
    """Quote a filesystem path as a SQLite string literal (escape quotes)."""
    return "'" + str(value).replace("'", "''") + "'"


def resolve_volume_dirs(data_dir: str,
                        hot_env: str = "HOT_DATA_DIR",
                        cold_env: str = "COLD_DATA_DIR") -> tuple[str, str]:
    """Resolve the hot/cold volume directories from environment.

    Backward compatible: with only ``DATA_DIR`` set the hot volume is that
    directory (the original single-volume layout, ``frames.db`` at its
    root) and the independent cold volume defaults to ``<data_dir>/cold``.
    """
    hot_dir = (os.environ.get(hot_env) or os.environ.get("HOT_DIR")
               or os.environ.get("HOT_VOLUME_DIR")
               or os.environ.get("HOT_VOLUME")
               or os.environ.get("HOT_STORAGE_DIR")
               or os.environ.get("HOT_DATA") or data_dir)
    cold_dir = (os.environ.get(cold_env) or os.environ.get("COLD_DIR")
                or os.environ.get("COLD_VOLUME_DIR")
                or os.environ.get("COLD_VOLUME")
                or os.environ.get("COLD_STORAGE_DIR")
                or os.environ.get("COLD_DATA_DIR_PATH")
                or os.environ.get("COLD_DATA_PATH")
                or os.environ.get("COLD_DATA")
                or os.path.join(hot_dir, "cold"))
    return os.path.abspath(hot_dir), os.path.abspath(cold_dir)


class DualFrameStore:
    """Hot/cold dual-persistent-volume facade over two :class:`FrameStore`.

    Layout / invariants
    -------------------

    * The **hot** volume owns the primary SQLite database (``frames.db``),
      the global monotonic ``next_seq`` counter and the ``erase`` table.
      Every new batch write and every erase is appended to the hot volume
      exactly as in the single-volume service.
    * The **cold** volume is an independent directory/volume with its own
      ``frames.db`` and append-only payload generations.  Migration copies
      selected hot *effective* frames into it preserving the original
      ``seq`` (no new sequence numbers are ever issued) and then deletes
      the hot rows.
    * A move is chunked and crash-safe without a cross-database transaction
      (those are not atomic across two WAL files under SIGKILL): for each
      chunk payload bytes are appended+fsync'd to the cold payload file,
      the cold rows commit in one cold-DB transaction, and only then are
      the hot rows deleted in one hot-DB transaction.  A kill between the
      two commits leaves an exact duplicate identity; startup reconciliation
      removes the hot copy and the merged reader dedups by key/seq.  A kill
      before the cold commit leaves the hot row untouched; the cold torn
      payload tail is truncated by per-volume recovery.
    * Reads merge ordered hot/cold streams and keep the largest seq per
      ``(channel, ts)`` at the requested commit point, applying the shared
      hot erase rules to both volumes.
    * Compaction runs ordered single-volume GC steps (hot frames, cold
      frames, then incorporate erases) so an erase is never dropped before
      its masking has been materialized in BOTH volumes; each volume then
      rewrites/VACUUMs independently under the shared gate/write lock.
    """

    def __init__(self, hot_dir: str, cold_dir: Optional[str] = None):
        self.hot_dir = os.path.abspath(hot_dir)
        self.cold_dir = os.path.abspath(
            cold_dir if cold_dir is not None else os.path.join(
                self.hot_dir, "cold"))
        self.hot = FrameStore(self.hot_dir)
        self.cold = FrameStore(self.cold_dir)
        # One logical gate for snapshots/streams across both volumes.
        self.gate = self.hot.gate
        self.cold.gate = self.hot.gate
        # All mutations, migration chunks and dual compaction serialize on
        # the hot engine's write lock (the global seq owner).
        self._write_lock = self.hot._write_lock
        self._migrate_lock = threading.Lock()
        self._opened = False
        self.last_migration: Optional[dict] = None
        self.migration_history: list[dict] = []

    # ------------------------------------------------------------------ open
    def open(self) -> None:
        os.makedirs(self.cold_dir, exist_ok=True)
        self.hot.open()
        self.cold.open()
        self._reconcile_placement()
        # Converge metadata after a crash that landed mid-compaction GC.
        try:
            self.boot_gc_sweep()
        except Exception:
            log.exception("boot GC sweep failed (will retry on compaction)")
        self._opened = True
        log.info("dual frame store ready: hot=%s cold=%s",
                 self.hot_dir, self.cold_dir)

    def close(self) -> None:
        if not self._opened:
            return
        try:
            self.hot.close()
        finally:
            self.cold.close()
        self._opened = False

    def _attach_cold(self, conn: sqlite3.Connection,
                     alias: str = "cold") -> None:
        conn.execute(
            f"ATTACH DATABASE {sql_quote_literal(self.cold.db_path)} "
            f"AS {alias}")

    def _attach_hot(self, conn: sqlite3.Connection,
                    alias: str = "hotv") -> None:
        conn.execute(
            f"ATTACH DATABASE {sql_quote_literal(self.hot.db_path)} "
            f"AS {alias}")

    def _reconcile_placement(self) -> int:
        """Remove hot rows whose exact identity already lives in cold.

        Completes the delete phase of a chunk move whose cold commit
        survived but whose hot delete did not (kill -9 window).  Hot-only
        transaction: only the hot database is written.
        """
        conn = self.hot._connect()
        removed = 0
        try:
            self._attach_cold(conn)
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "DELETE FROM frame WHERE EXISTS ("
                "SELECT 1 FROM cold.frame c "
                "WHERE c.channel = frame.channel "
                "  AND c.ts = frame.ts AND c.seq = frame.seq)")
            removed = int(cur.rowcount or 0)
            if removed:
                conn.execute(
                    "INSERT INTO kv(key, value) VALUES('reclaim_pending','1') "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value")
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        if removed:
            log.warning("placement reconciliation removed %s duplicated "
                        "hot row(s) already present in cold", removed)
        return removed

    # ------------------------------------------------------------- mutation
    def max_seq(self) -> int:
        return self.hot.max_seq()

    def write_batch(self, frames: list[tuple[str, int, bytes]]) -> int:
        # New batches always land in the hot volume; seq counter unchanged
        # in semantics and location.
        return self.hot.write_batch(frames)

    def erase_interval(self, channel: str, t0: int, t1: int) -> int:
        # Erase records live in the hot volume and mask frames in both.
        return self.hot.erase_interval(channel, t0, t1)

    def checkpoint_passive(self) -> None:
        self.hot.checkpoint_passive()
        self.cold.checkpoint_passive()

    def checkpoint_truncate(self) -> None:
        self.hot.checkpoint_truncate()
        self.cold.checkpoint_truncate()

    @property
    def _payload_gen(self) -> int:
        # Compactor reports the primary (hot) generation.
        return self.hot._payload_gen

    # --------------------------------------------------------------- stats
    def _net_by_volume(self, seq: int) -> tuple[int, int, int, int]:
        """Return (hot_net, cold_net, hot_effective_frames,
        cold_effective_frames) at commit point ``seq``."""
        conn = self.hot._connect()
        try:
            self._attach_cold(conn)
            row = conn.execute(NET_BY_VOLUME_SQL,
                               (seq, seq, seq, seq, seq, seq)).fetchall()
        finally:
            conn.close()
        nets = {"hot": (0, 0), "cold": (0, 0)}
        for r in row:
            nets[str(r["vol"])] = (int(r["net"] or 0),
                                   int(r["frames"] or 0))
        return (nets["hot"][0], nets["cold"][0],
                nets["hot"][1], nets["cold"][1])

    def stats(self) -> dict:
        max_seq = self.hot.max_seq()
        net_hot, net_cold, frames_hot, frames_cold = \
            self._net_by_volume(max_seq)
        hot_vol, hot_parts = self.hot.volume_bytes()
        cold_vol, cold_parts = self.cold.volume_bytes()
        hot_rows = self._frame_row_count(self.hot)
        cold_rows = self._frame_row_count(self.cold)
        hot_db = self.hot._file_size("frames.db")
        cold_db = self.cold._file_size("frames.db")
        hot_wal = self.hot._file_size("frames.db-wal")
        cold_wal = self.cold._file_size("frames.db-wal")
        hot_shm = self.hot._file_size("frames.db-shm")
        cold_shm = self.cold._file_size("frames.db-shm")
        stats = {
            "max_seq": max_seq,
            # Logical total keeps the original meaning (all effective
            # payload across the repository, whichever volume owns it).
            "net_payload_bytes": net_hot + net_cold,
            "volume_bytes": hot_vol + cold_vol,
            # Backward-compatible primary-volume file fields.
            "db_bytes": hot_db,
            "wal_bytes": hot_wal,
            "shm_bytes": hot_shm,
            "payload_generation": self.hot._payload_gen,
            "data_dir": self.hot_dir,
            "file_count": len(hot_parts) + len(cold_parts),
            "files": hot_parts,
            # New per-volume breakdown (many alias keys for clients).
            "hot_net_payload_bytes": net_hot,
            "cold_net_payload_bytes": net_cold,
            "hot_effective_payload_bytes": net_hot,
            "cold_effective_payload_bytes": net_cold,
            "hot_net_payload": net_hot,
            "cold_net_payload": net_cold,
            "hot_net": net_hot,
            "cold_net": net_cold,
            "hot_effective_frames": frames_hot,
            "cold_effective_frames": frames_cold,
            "hot_frame_count": frames_hot,
            "cold_frame_count": frames_cold,
            "hot_physical_rows": hot_rows,
            "cold_physical_rows": cold_rows,
            "hot_volume_bytes": hot_vol,
            "cold_volume_bytes": cold_vol,
            "hot_volume": hot_vol,
            "cold_volume": cold_vol,
            "hot_disk_bytes": hot_vol,
            "cold_disk_bytes": cold_vol,
            "hot_db_bytes": hot_db,
            "cold_db_bytes": cold_db,
            "hot_wal_bytes": hot_wal,
            "cold_wal_bytes": cold_wal,
            "hot_shm_bytes": hot_shm,
            "cold_shm_bytes": cold_shm,
            "hot_payload_generation": self.hot._payload_gen,
            "cold_payload_generation": self.cold._payload_gen,
            "hot_data_dir": self.hot_dir,
            "cold_data_dir": self.cold_dir,
            "hot_files": hot_parts,
            "cold_files": cold_parts,
            "volumes": {
                "hot": {
                    "role": "hot",
                    "dir": self.hot_dir,
                    "net_payload_bytes": net_hot,
                    "effective_payload_bytes": net_hot,
                    "effective_frames": frames_hot,
                    "frame_count": frames_hot,
                    "physical_rows": hot_rows,
                    "volume_bytes": hot_vol,
                    "disk_bytes": hot_vol,
                    "db_bytes": hot_db,
                    "wal_bytes": hot_wal,
                    "shm_bytes": hot_shm,
                    "payload_generation": self.hot._payload_gen,
                    "files": hot_parts,
                },
                "cold": {
                    "role": "cold",
                    "dir": self.cold_dir,
                    "net_payload_bytes": net_cold,
                    "effective_payload_bytes": net_cold,
                    "effective_frames": frames_cold,
                    "frame_count": frames_cold,
                    "physical_rows": cold_rows,
                    "volume_bytes": cold_vol,
                    "disk_bytes": cold_vol,
                    "db_bytes": cold_db,
                    "wal_bytes": cold_wal,
                    "shm_bytes": cold_shm,
                    "payload_generation": self.cold._payload_gen,
                    "files": cold_parts,
                },
            },
            "migration": {
                "last": self.last_migration,
                "history_count": len(self.migration_history),
            },
            **self.gate.counts(),
        }
        return stats

    @staticmethod
    def _frame_row_count(volume: FrameStore) -> int:
        conn = volume._connect()
        try:
            row = conn.execute("SELECT COUNT(*) FROM frame").fetchone()
            return int(row[0]) if row else 0
        finally:
            conn.close()

    # ----------------------------------------------------------------- reads
    def iter_frames(self, channel: str, t0: int, t1: int,
                    seq: int) -> Iterator[tuple[str, int, int, bytes]]:
        """Merge the two volume streams in time order without duplicates.

        Each volume's SQL already yields its local winning version at
        commit point ``seq`` with the shared erase rules applied.  The two
        result sets are primary-key range scans ordered by ``ts``; this
        generator merge emits the smaller timestamp and, on equal ts, the
        larger global seq (the loser local version is discarded).  Only
        one payload (≤256 KiB) is resident at a time.  Caller holds
        ``gate.read_guard()`` for the iteration.
        """
        hconn = self.hot._connect()
        cconn = self.cold._connect()
        hfds: dict[int, int] = {}
        cfds: dict[int, int] = {}
        hcur = None
        ccur = None
        try:
            hcur = hconn.execute(
                READ_SQL, (channel, t0, t1, seq, seq, seq))
            self._attach_hot(cconn)
            ccur = cconn.execute(
                COLD_READ_SQL, (channel, t0, t1, seq, seq, seq))

            hrow = hcur.fetchone()
            crow = ccur.fetchone()
            while hrow is not None or crow is not None:
                choose_hot: bool
                advance_loser_cold = False
                advance_loser_hot = False
                if hrow is None:
                    choose_hot = False
                elif crow is None:
                    choose_hot = True
                elif int(hrow["ts"]) < int(crow["ts"]):
                    choose_hot = True
                elif int(crow["ts"]) < int(hrow["ts"]):
                    choose_hot = False
                else:
                    # Same key timestamp in both volumes: global max seq
                    # wins; an exact-seq duplicate (crash overlap) prefers
                    # the hot copy (the pending delete target).
                    if int(hrow["seq"]) >= int(crow["seq"]):
                        choose_hot = True
                        advance_loser_cold = True
                    else:
                        choose_hot = False
                        advance_loser_hot = True

                if choose_hot:
                    row = hrow
                    fd = self.hot._payload_fd_for(int(row["pgen"]), hfds)
                    payload = _pread_all(
                        fd, int(row["plen"]), int(row["poff"]))
                    yield (row["channel"], int(row["ts"]),
                           int(row["seq"]), payload)
                    hrow = hcur.fetchone()
                    if advance_loser_cold:
                        crow = ccur.fetchone()
                else:
                    row = crow
                    fd = self.cold._payload_fd_for(int(row["pgen"]), cfds)
                    payload = _pread_all(
                        fd, int(row["plen"]), int(row["poff"]))
                    yield (row["channel"], int(row["ts"]),
                           int(row["seq"]), payload)
                    crow = ccur.fetchone()
                    if advance_loser_hot:
                        hrow = hcur.fetchone()
        finally:
            if hcur is not None:
                try:
                    hcur.close()
                except sqlite3.Error:
                    pass
            if ccur is not None:
                try:
                    ccur.close()
                except sqlite3.Error:
                    pass
            hconn.close()
            cconn.close()
            for fd in list(hfds.values()) + list(cfds.values()):
                try:
                    os.close(fd)
                except OSError:
                    pass

    # ------------------------------------------------------------- migration
    @staticmethod
    def _migrate_sql(channel_list: Optional[list[str]]) -> tuple[str, int]:
        if channel_list:
            placeholders = ",".join("?" for _ in channel_list)
            clause = f"AND h.channel IN ({placeholders})"
            return MIGRATE_SELECT_SQL.format(channel_clause=clause), \
                1 + len(channel_list)
        return MIGRATE_SELECT_SQL.format(channel_clause=""), 1

    def migrate_cold(self, cutoff: int,
                     channel: Optional[str] = None,
                     channels: Optional[list[str]] = None,
                     dry_run: bool = False) -> dict:
        """Sweep hot effective frames with ``ts <= cutoff`` into cold.

        Preserves original seq values (no counter allocation).  Invalid
        parameters are validated by the caller/API layer; this method only
        performs state-changing work after validation.
        """
        with self._migrate_lock:
            if dry_run:
                return self._migrate_dry_run(cutoff, channel, channels)
            with self._write_lock:
                return self._migrate_locked(cutoff, channel, channels)

    def _channel_list(self, channel: Optional[str],
                      channels: Optional[list[str]]) -> Optional[list[str]]:
        if channels:
            seen: list[str] = []
            for ch in channels:
                if ch not in seen:
                    seen.append(ch)
            return seen
        return [channel] if channel is not None else None

    def _migrate_dry_run(self, cutoff: int, channel: Optional[str],
                         channels: Optional[list[str]]) -> dict:
        ch_list = self._channel_list(channel, channels)
        sql, n_params = self._migrate_sql(ch_list)
        params: list = [cutoff]
        if ch_list:
            params.extend(ch_list)
        conn = self.hot._connect()
        try:
            self._attach_cold(conn)
            cur = conn.execute(
                f"SELECT COUNT(*) AS n, COALESCE(SUM(plen),0) AS b "
                f"FROM ({sql})", params)
            row = cur.fetchone()
            return {"ok": True, "dry_run": True, "kind": "migrate_to_cold",
                    "cutoff": cutoff, "channel": channel,
                    "channels": ch_list or [],
                    "moved": int(row["n"]), "count": int(row["n"]),
                    "payload_bytes": int(row["b"]),
                    "bytes": int(row["b"])}
        finally:
            conn.close()

    def _migrate_locked(self, cutoff: int, channel: Optional[str],
                        channels: Optional[list[str]]) -> dict:
        ch_list = self._channel_list(channel, channels)
        sql, _n = self._migrate_sql(ch_list)
        params: list = [cutoff]
        if ch_list:
            params.extend(ch_list)

        rconn = self.hot._connect()   # streaming selection (WAL snapshot)
        wconn = self.hot._connect()   # hot delete transactions
        cconn = self.cold._connect()  # cold insert transactions
        source_fds: dict[int, int] = {}
        moved = 0
        moved_bytes = 0
        started = time.monotonic()
        try:
            self._attach_cold(rconn)
            cur = rconn.execute(sql, params)

            chunk: list[tuple[sqlite3.Row, bytes]] = []
            chunk_bytes = 0

            def flush() -> None:
                nonlocal moved, moved_bytes, chunk_bytes
                if not chunk:
                    return
                payloads = [data for _row, data in chunk]
                refs = self.cold._append_payloads_locked(payloads)
                # 1) Durably insert into the cold volume first.
                cconn.execute("BEGIN IMMEDIATE")
                try:
                    cconn.executemany(
                        "INSERT INTO frame(channel, ts, seq, pgen, poff, plen) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        [(row["channel"], int(row["ts"]), int(row["seq"]),
                          gen, poff, plen)
                         for (row, _data), (poff, plen, gen)
                         in zip(chunk, refs)])
                    cconn.execute("COMMIT")
                except Exception:
                    try:
                        cconn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                    raise
                # 2) Only after the cold commit succeeds, remove the hot
                #    rows and mark hot payload reclaim pending.
                wconn.execute("BEGIN IMMEDIATE")
                try:
                    wconn.executemany(
                        "DELETE FROM frame "
                        "WHERE channel = ? AND ts = ? AND seq = ?",
                        [(row["channel"], int(row["ts"]), int(row["seq"]))
                         for row, _data in chunk])
                    wconn.execute(
                        "INSERT INTO kv(key, value) "
                        "VALUES('reclaim_pending', '1') "
                        "ON CONFLICT(key) DO UPDATE SET value = excluded.value")
                    wconn.execute("COMMIT")
                except Exception:
                    try:
                        wconn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                    raise
                moved += len(chunk)
                moved_bytes += chunk_bytes
                chunk.clear()
                chunk_bytes = 0

            for row in cur:
                gen = int(row["pgen"])
                fd = self.hot._payload_fd_for(gen, source_fds)
                data = _pread_all(fd, int(row["plen"]), int(row["poff"]))
                chunk.append((row, data))
                chunk_bytes += len(data)
                if len(chunk) >= MIGRATE_CHUNK_ROWS or \
                        chunk_bytes >= MIGRATE_CHUNK_BYTES:
                    flush()
            cur.close()
            flush()
        finally:
            try:
                wconn.close()
            except Exception:
                pass
            try:
                cconn.close()
            except Exception:
                pass
            rconn.close()
            for fd in source_fds.values():
                try:
                    os.close(fd)
                except OSError:
                    pass

        max_seq = self.hot.max_seq()
        stats = self.stats()
        result = {
            "ok": True,
            "kind": "migrate_to_cold",
            "action": "migrate_to_cold",
            "target": "cold",
            "cutoff": cutoff,
            "cutoff_us": cutoff,
            "until": cutoff,
            "max_ts": cutoff,
            "channel": channel,
            "channels": ch_list or [],
            "scope": "channel" if ch_list else "all",
            "moved": moved,
            "moved_count": moved,
            "moved_rows": moved,
            "moved_frames": moved,
            "migrated": moved,
            "migrated_frames": moved,
            "relocated": moved,
            "relocated_frames": moved,
            "total_moved": moved,
            "frames": moved,
            "count": moved,
            "accepted": moved,
            "payload_bytes": moved_bytes,
            "moved_bytes": moved_bytes,
            "moved_payload_bytes": moved_bytes,
            "relocated_bytes": moved_bytes,
            "bytes": moved_bytes,
            "duration_ms": int((time.monotonic() - started) * 1000),
            # Migration never allocates a seq; report the unchanged head.
            "seq": max_seq,
            "sequence": max_seq,
            "max_seq": max_seq,
            "hot": stats["volumes"]["hot"],
            "cold": stats["volumes"]["cold"],
            "hot_net_payload_bytes": stats["hot_net_payload_bytes"],
            "cold_net_payload_bytes": stats["cold_net_payload_bytes"],
            "hot_volume_bytes": stats["hot_volume_bytes"],
            "cold_volume_bytes": stats["cold_volume_bytes"],
            "net_payload_bytes": stats["net_payload_bytes"],
            "volume_bytes": stats["volume_bytes"],
        }
        self.last_migration = dict(result)
        self.migration_history.append(
            {k: v for k, v in result.items()
             if k not in ("hot", "cold")})
        if len(self.migration_history) > 20:
            self.migration_history = self.migration_history[-20:]
        log.info("migrate-to-cold cutoff=%s channels=%s moved=%s "
                 "bytes=%s in %sms", cutoff, ch_list or "ALL", moved,
                 moved_bytes, result["duration_ms"])
        return result

    # ----------------------------------------------------------- compaction
    def _gc_volume_frames(self, volume: str, h: int) -> int:
        """GC dead frame rows in one volume using cross-volume knowledge.

        Single written database per call (the opposite volume / erase table
        are only ATTACHed for reads), so each step is atomic under kill.
        Returns the number of frame rows deleted.
        """
        deleted = 0
        if volume == "hot":
            conn = self.hot._connect()
            self._attach_cold(conn)
            target = "frame"
            other = "cold.frame"
            erase_ref = "erase"
        else:
            conn = self.cold._connect()
            self._attach_hot(conn)
            target = "frame"
            other = "hotv.frame"
            erase_ref = "hotv.erase"
        try:
            conn.execute("PRAGMA busy_timeout=60000")
            conn.execute("BEGIN IMMEDIATE")
            # Exact-identity duplicates from an interrupted chunk move
            # (hot side only; the cold copy is the committed one).
            if volume == "hot":
                cur = conn.execute(
                    "DELETE FROM frame WHERE EXISTS ("
                    "SELECT 1 FROM cold.frame c "
                    "WHERE c.channel = frame.channel "
                    "  AND c.ts = frame.ts AND c.seq = frame.seq)")
                deleted += int(cur.rowcount or 0)

            # Superseded versions: a newer row (seq <= H) exists in either
            # volume for the same (channel, ts).
            cur = conn.execute(
                f"""
                DELETE FROM {target}
                WHERE seq <= ?
                  AND EXISTS (
                        SELECT 1 FROM (
                            SELECT channel, ts, seq FROM frame
                            UNION ALL
                            SELECT channel, ts, seq FROM {other}
                        ) f2
                        WHERE f2.channel = {target}.channel
                          AND f2.ts = {target}.ts
                          AND f2.seq > {target}.seq
                          AND f2.seq <= ?
                  )
                """,
                (h, h))
            deleted += int(cur.rowcount or 0)

            # Frames masked by an incorporated-or-not erase with
            # e.seq >= f.seq and e.seq <= H.  The erase table is owned by
            # the hot volume; for cold GC it is read via the hotv attach.
            cur = conn.execute(
                f"""
                DELETE FROM {target}
                WHERE seq <= ?
                  AND EXISTS (
                        SELECT 1 FROM {erase_ref} e
                        WHERE e.channel = {target}.channel
                          AND e.t0 <= {target}.ts
                          AND {target}.ts <= e.t1
                          AND e.seq >= {target}.seq
                          AND e.seq <= ?
                  )
                """,
                (h, h))
            deleted += int(cur.rowcount or 0)
            conn.execute("COMMIT")
            return deleted
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def _incorporate_erases(self, h: int) -> int:
        """Delete erase records with seq <= H after both volumes' GC ran."""
        conn = self.hot._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute("DELETE FROM erase WHERE seq <= ?", (h,))
            conn.execute("COMMIT")
            return int(cur.rowcount or 0)
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def _reclaim_pending(self) -> bool:
        conn = self.hot._connect()
        try:
            row = conn.execute(
                "SELECT value FROM kv WHERE key='reclaim_pending'").fetchone()
            return bool(row and int(row[0]) == 1)
        finally:
            conn.close()

    def _set_reclaim_pending(self, value: int) -> None:
        conn = self.hot._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "INSERT INTO kv(key, value) VALUES('reclaim_pending', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (str(value),))
            conn.execute("COMMIT")
        finally:
            conn.close()

    def boot_gc_sweep(self) -> int:
        """Idempotent metadata convergence after (re)start.

        Runs the ordered GC steps at the current head but does not rewrite
        payload files; reclaims nothing physically until the next compact
        cycle.  Safe because restart means no snapshots/streams exist.
        """
        h = self.hot.max_seq()
        deleted_hot = self._gc_volume_frames("hot", h)
        deleted_cold = self._gc_volume_frames("cold", h)
        self._incorporate_erases(h)
        total = deleted_hot + deleted_cold
        if total:
            log.info("boot GC sweep at H=%s removed %s hot / %s cold rows",
                     h, deleted_hot, deleted_cold)
        return total

    def compact_at(self, anchor: Optional[int] = None,
                   full: bool = False) -> dict:
        """One dual-volume compaction cycle.

        Caller (Compactor) holds the cycle lock and the gate exclusive
        token.  The global write lock serializes against writes, erases
        and migration for the whole metadata + rewrite sequence.
        """
        with self._write_lock:
            h = self.hot.max_seq() if anchor is None else anchor
            deleted_hot = self._gc_volume_frames("hot", h)
            deleted_cold = self._gc_volume_frames("cold", h)
            self._incorporate_erases(h)
            deleted = deleted_hot + deleted_cold
            reclaim_flag = self._reclaim_pending()
            need_reclaim = full or deleted > 0 or reclaim_flag
            rewrote_hot = False
            rewrote_cold = False
            vacuumed = False
            if need_reclaim:
                # Rewrite each volume's surviving payload into a fresh
                # generation and rebuild its SQLite file.  Each rewrite is
                # streaming and bounded by the largest payload.
                self.hot._rewrite_payloads()
                rewrote_hot = True
                self.cold._rewrite_payloads()
                rewrote_cold = True
                self.hot.checkpoint_truncate()
                self.cold.checkpoint_truncate()
                self.hot._vacuum_with_retry()
                self.cold._vacuum_with_retry()
                self.hot.checkpoint_truncate()
                self.cold.checkpoint_truncate()
                self._set_reclaim_pending(0)
                vacuumed = True
            else:
                self.hot.checkpoint_passive()
                self.cold.checkpoint_passive()
            log.info(
                "dual compaction anchor=%s deleted hot=%s cold=%s "
                "rewrote hot=%s cold=%s vacuumed=%s full=%s "
                "gens hot=%s cold=%s",
                h, deleted_hot, deleted_cold, rewrote_hot, rewrote_cold,
                vacuumed, full, self.hot._payload_gen,
                self.cold._payload_gen)
            return {
                "anchor": h,
                "deleted": deleted,
                "deleted_hot": deleted_hot,
                "deleted_cold": deleted_cold,
                "rewrote": rewrote_hot or rewrote_cold,
                "rewrote_hot": rewrote_hot,
                "rewrote_cold": rewrote_cold,
                "vacuumed": vacuumed,
                "payload_generation": self.hot._payload_gen,
                "cold_payload_generation": self.cold._payload_gen,
            }


class Compactor:
    """Background + on-demand compaction coordinator."""

    DEBOUNCE_SECONDS = 0.25
    BUSY_RETRY_SECONDS = 1.0

    def __init__(self, store: FrameStore):
        self.store = store
        self.gate = store.gate
        self._cycle_lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._epoch = 0
        self._epoch_lock = threading.Lock()
        self.cycles_run = 0
        self.last_result: Optional[dict] = None
        self.last_error: Optional[str] = None

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._loop, name="frame-compactor", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=15)

    def mark_dirty(self) -> None:
        with self._epoch_lock:
            self._epoch += 1
        self._wake.set()

    def _epoch_value(self) -> int:
        with self._epoch_lock:
            return self._epoch

    def _loop(self) -> None:
        seen_epoch = 0
        while not self._stop.is_set():
            epoch = self._epoch_value()
            if epoch == seen_epoch:
                # No new mutation: block until a write mark or a gate-clear
                # wake (the 1s timeout is just a safety tick).
                self._wake.wait(timeout=1.0)
                self._wake.clear()
                if self._stop.is_set():
                    return
                continue
            # Coalesce a burst of writes/erases.
            if self._stop.wait(self.DEBOUNCE_SECONDS):
                return
            self._wake.clear()
            try:
                result = self.run_cycle(requested=False, include_stats=False)
            except Exception:
                self.last_error = "compaction loop error"
                log.exception("background compaction cycle failed")
                result = {"ok": False}
            # If the gate was busy (open snapshot/stream) or an on-demand
            # cycle holds the lock, keep the epoch pending and retry shortly;
            # the gate on_clear callback also wakes us immediately on release.
            if not result.get("compacted", False) and \
                    result.get("reason") in ("gate_busy",
                                             "cycle_in_progress"):
                if self._stop.wait(self.BUSY_RETRY_SECONDS):
                    return
                continue
            seen_epoch = self._epoch_value()

    def run_cycle(self, requested: bool = False,
                  include_stats: Optional[bool] = None) -> dict:
        """Run one compaction cycle.  Safe from HTTP or the background loop."""
        if include_stats is None:
            include_stats = requested
        if not self._cycle_lock.acquire(timeout=30 if requested else 0.2):
            return {"ok": True, "compacted": False,
                    "reason": "cycle_in_progress"}
        try:
            self.store.checkpoint_passive()
            if not self.gate.try_acquire_exclusive():
                result = {"ok": True, "compacted": False,
                          "reason": "gate_busy", "gate": self.gate.counts()}
                self.last_result = result
                return result

            try:
                stats_before = self.store.stats() if include_stats else None
                comp = self.store.compact_at(full=requested)
                self.cycles_run += 1
                stats_after = self.store.stats() if include_stats else None
                result: dict = {
                    "ok": True,
                    "compacted": True,
                    **comp,
                    "payload_generation": self.store._payload_gen,
                    "cycles": self.cycles_run,
                    "gate": self.gate.counts(),
                }
                if stats_after is not None:
                    result["stats"] = stats_after
                    result["volume_before"] = (
                        stats_before["volume_bytes"] if stats_before else None)
                    result["volume_after"] = stats_after["volume_bytes"]
                    result["net_payload_bytes"] = \
                        stats_after["net_payload_bytes"]
                self.last_result = result
                self.last_error = None
                log.info(
                    "compaction cycle #%s %s gen=%s%s",
                    self.cycles_run, comp, self.store._payload_gen,
                    (" volume=%s net=%s" % (
                        stats_after["volume_bytes"],
                        stats_after["net_payload_bytes"]))
                    if stats_after else "")
                return result
            except Exception as exc:
                self.last_error = str(exc)
                log.exception("compaction cycle failed")
                return {"ok": False, "compacted": False, "error": str(exc)}
            finally:
                self.gate.release_exclusive()
        finally:
            self._cycle_lock.release()
