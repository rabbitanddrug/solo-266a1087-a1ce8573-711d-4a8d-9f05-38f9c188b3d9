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
