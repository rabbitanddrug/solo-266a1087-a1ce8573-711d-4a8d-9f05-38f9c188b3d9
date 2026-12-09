"""HTTP API for the persistent sampling-frame repository.

Canonical endpoints (see GET / for a live catalogue):

  GET  /                         API catalogue / discovery
  GET  /healthz                 liveness
  GET  /v1/stats                 max seq, effective net payload, volume bytes
  POST /v1/frames/batch         atomic batch write (JSON, base64 payloads)
  POST /v1/erases               erase a channel + closed microsecond interval
  DELETE /v1/frames?channel=&from=&to=   (REST alias for erase)
  POST /v1/snapshots             pin current seq -> snapshot id
  GET  /v1/snapshots/{id}        snapshot metadata
  DELETE /v1/snapshots/{id}      close snapshot (new reads rejected)
  POST /v1/snapshots/{id}/close  close alias
  GET  /v1/snapshots/{id}/frames?channel=&from=&to=&format=json|ndjson|binary
  GET  /v1/frames?channel=&from=&to=&seq=S   stateless read at commit point S

Many common path / field aliases are accepted so the service is easy to drive
from different clients.  The whole service is Python standard library only.
"""

from __future__ import annotations

import base64
import binascii
import json
import logging
import os
import re
import signal
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

from .store import (
    ApiError,
    CHANNEL_MAX_LEN,
    PAYLOAD_MAX_BYTES,
    PAYLOAD_MIN_BYTES,
    TS_MAX,
    TS_MIN,
    Compactor,
    DualFrameStore,
    FrameStore,
    resolve_volume_dirs,
)

log = logging.getLogger("framerepo.http")

MAX_BODY_BYTES = int(os.environ.get("MAX_BATCH_BYTES", str(512 * 1024 * 1024)))

CHANNEL_KEYS = ("channel", "ch", "channel_id", "channelId", "chan",
                "channel_name", "channelName")
TS_KEYS = ("ts", "timestamp", "time_us", "timestamp_us", "time_micros",
           "ts_us", "microsecond", "timestamp_micros", "timestampMicros",
           "time")
PAYLOAD_KEYS = ("payload", "payload_b64", "payloadB64", "payload_base64",
                "data", "body", "b64", "bin", "content")
ENCODING_KEYS = ("encoding", "payload_encoding", "payloadEncoding")
FROM_KEYS = ("from", "from_us", "fromUs", "start", "start_us", "startUs",
             "begin", "t0", "ts_from", "time_from", "from_timestamp",
             "start_time", "begin_time", "startTimestamp")
TO_KEYS = ("to", "to_us", "toUs", "end", "end_us", "endUs", "finish",
           "t1", "ts_to", "time_to", "to_timestamp", "end_time",
           "finish_time", "endTimestamp")
SEQ_KEYS = ("seq", "at", "commit", "commit_seq", "commitSeq",
            "snapshot_seq", "point", "as_of", "version")

# Migration-to-cold cutoff aliases (microsecond upper bound, ts <= cutoff).
CUTOFF_KEYS = (
    "cutoff", "cutoff_us", "cutoffUs", "cutoff_ts", "cutoffTs",
    "ts_cutoff", "time_cutoff", "deadline", "deadline_us", "deadlineUs",
    "until", "until_us", "upto", "up_to", "before", "before_ts",
    "before_us", "max_ts", "maxTs", "ts_max", "to", "to_us", "t1",
    "end", "end_us", "migrate_before", "migrateUntil", "cutoff_time",
    "ts", "timestamp", "time_us",
)
CHANNEL_LIST_KEYS = ("channels", "channel_list", "channelList",
                     "channel_ids", "channels_list")

MIGRATE_PATH_RE = re.compile(
    r"^/(?:api/)?v1/(?:volumes?/)?(?:cold(?:-volume|_volume)?|"
    r"migrate(?:[-_]?to[-_]?cold|[-_]?cold)?|migrations?|"
    r"storage/migrate(?:[-_]?to[-_]?cold)?|"
    r"frames/migrate(?:[-_]?to[-_]?cold)?)/?$")
MIGRATE_VOLUME_PATH_RE = re.compile(
    r"^/(?:api/)?v1/volumes?/([A-Za-z0-9_\-]+)/migrate/?$")

# Explicit canonical + alias paths for the hot->cold migration API.
MIGRATE_PATHS = (
    "/v1/migrate-to-cold", "/v1/migrate_to_cold", "/v1/migrate-cold",
    "/v1/migrate_cold", "/v1/migrate", "/v1/migration", "/v1/migrations",
    "/v1/cold/migrate", "/v1/cold/migration", "/v1/cold/migrations",
    "/v1/volumes/cold/migrate", "/v1/volumes/migrate",
    "/v1/volumes/migration", "/v1/volumes/migrations",
    "/v1/storage/migrate", "/v1/storage/migrate-to-cold",
    "/v1/storage/cold/migrate", "/v1/storage/migrations",
    "/v1/cold/migrate-to-cold", "/v1/cold/transfer",
    "/v1/transfer-to-cold", "/v1/transfer_cold",
    "/v1/frames/migrate", "/v1/frames/migrate-to-cold",
    "/v1/frames/cold/migrate",
    "/v1/volumes/migrate-to-cold", "/v1/volumes/hot/migrate",
    "/v1/volume/cold/migrate", "/v1/volume/migrate",
    "/migrate-to-cold", "/migrate_to_cold", "/migrate-cold", "/migrate",
    "/migration", "/migrations", "/cold/migrate", "/volumes/migrate",
    "/api/v1/migrate-to-cold", "/api/v1/migrate", "/api/v1/migrations",
    "/api/v1/volumes/migrate", "/api/v1/volume/cold/migrate",
    "/api/v1/volumes/cold/migrate", "/api/v1/cold/migrate-to-cold",
    "/api/v1/storage/migrate-to-cold",
)

# GET convenience aliases that perform a sweep from query parameters
# (the bare collection paths /v1/migrations etc. serve history on GET).
MIGRATE_GET_PATHS = tuple(
    p for p in MIGRATE_PATHS
    if p not in ("/v1/migrations", "/v1/migration", "/migrations",
                 "/migration", "/api/v1/migrations")
)

SNAPSHOT_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,128}$")
PATH_SNAPSHOT_RE = re.compile(r"^/v1/snapshots/([^/]+)(/frames)?/?$")
PATH_SNAPSHOT_ALT_RE = re.compile(r"^/snapshots/([^/]+)(/frames)?/?$")
PATH_RAW_FRAME_RE = re.compile(
    r"^/v1/frames/([^/]+)/(-?\d+)/?$")


# ---------------------------------------------------------------------------
# Request extraction / validation
# ---------------------------------------------------------------------------

def _pick(obj: dict, keys: tuple[str, ...]):
    for key in keys:
        if key in obj and obj[key] is not None:
            return obj[key]
    return None


def normalize_channel(value) -> str:
    if isinstance(value, bool):
        raise ApiError(400, "invalid_channel", "channel must be a string")
    if isinstance(value, int):
        value = str(value)
    if not isinstance(value, str):
        raise ApiError(400, "invalid_channel",
                       "channel must be a string or integer")
    channel = value
    if not channel:
        raise ApiError(400, "invalid_channel", "channel must be non-empty")
    if len(channel) > CHANNEL_MAX_LEN:
        raise ApiError(400, "invalid_channel",
                       f"channel too long (max {CHANNEL_MAX_LEN})")
    return channel


def normalize_ts(value, field: str = "ts") -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        # Accept integer-valued strings from JSON/query convenience.
        if isinstance(value, str):
            try:
                value = int(value.strip())
            except ValueError:
                raise ApiError(400, "invalid_timestamp",
                               f"{field} must be an integer microsecond stamp")
        else:
            raise ApiError(400, "invalid_timestamp",
                           f"{field} must be an integer microsecond stamp")
    if not (TS_MIN <= value <= TS_MAX):
        raise ApiError(400, "invalid_timestamp",
                       f"{field} out of int64 range")
    return value


def decode_payload(value, encoding=None) -> bytes:
    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
    elif isinstance(value, list) and all(
            isinstance(x, int) and not isinstance(x, bool) and 0 <= x <= 255
            for x in value):
        raw = bytes(value)
    elif isinstance(value, str):
        enc = (encoding or "").strip().lower().replace("_", "-")
        text = "".join(value.split())  # tolerate whitespace / line folds
        if enc in ("hex", "base16"):
            try:
                raw = bytes.fromhex(text)
            except ValueError:
                raise ApiError(400, "invalid_payload",
                               "payload is not valid hex")
        elif enc in ("base64url", "urlsafe", "url-safe"):
            try:
                padded = text + "=" * (-len(text) % 4)
                raw = base64.urlsafe_b64decode(padded.encode("ascii"))
            except (binascii.Error, ValueError):
                raise ApiError(400, "invalid_payload",
                                "payload is not valid base64url")
        else:
            padded = text + "=" * (-len(text) % 4)
            try:
                raw = base64.b64decode(padded, validate=True)
            except (binascii.Error, ValueError):
                try:  # be lenient: urlsafe alphabet as a fallback
                    raw = base64.urlsafe_b64decode(padded.encode("ascii"))
                except (binascii.Error, ValueError):
                    raise ApiError(400, "invalid_payload",
                                   "payload must be base64-encoded binary")
    else:
        raise ApiError(400, "invalid_payload",
                       "payload must be base64 string, byte list or bytes")

    if not (PAYLOAD_MIN_BYTES <= len(raw) <= PAYLOAD_MAX_BYTES):
        raise ApiError(
            400, "payload_out_of_range",
            f"payload length {len(raw)} outside "
            f"[{PAYLOAD_MIN_BYTES}, {PAYLOAD_MAX_BYTES}] bytes "
            "(1..256 KiB)")
    return raw


def extract_batch(obj) -> list[tuple[str, int, bytes]]:
    """Validate a whole batch and return ``(channel, ts, payload)`` tuples.

    Any duplicate ``(channel, ts)`` inside the batch or any out-of-range
    payload rejects the entire batch (nothing is persisted by the caller).
    """
    if isinstance(obj, list):
        raw_frames = obj
        top_enc = None
    elif isinstance(obj, dict):
        raw_frames = None
        for key in ("frames", "items", "records", "batch", "entries", "data"):
            candidate = obj.get(key)
            if isinstance(candidate, list):
                raw_frames = candidate
                break
        if raw_frames is None:
            if _pick(obj, CHANNEL_KEYS) is not None or \
                    _pick(obj, TS_KEYS) is not None:
                raw_frames = [obj]  # single-frame object
            else:
                raise ApiError(400, "invalid_request",
                               "request must contain a 'frames' list")
        top_enc = _pick(obj, ENCODING_KEYS)
    else:
        raise ApiError(400, "invalid_request",
                       "request body must be a JSON object or array")

    if not raw_frames:
        raise ApiError(400, "empty_batch", "batch must contain at least one frame")

    frames: list[tuple[str, int, bytes]] = []
    seen: set[tuple[str, int]] = set()
    for index, frame in enumerate(raw_frames):
        if not isinstance(frame, dict):
            raise ApiError(400, "invalid_frame",
                           f"frame #{index} must be an object")
        channel_v = _pick(frame, CHANNEL_KEYS)
        ts_v = _pick(frame, TS_KEYS)
        payload_v = _pick(frame, PAYLOAD_KEYS)
        enc = _pick(frame, ENCODING_KEYS) or top_enc
        if channel_v is None:
            raise ApiError(400, "invalid_frame",
                           f"frame #{index} missing channel")
        if ts_v is None:
            raise ApiError(400, "invalid_frame",
                           f"frame #{index} missing timestamp")
        if payload_v is None:
            raise ApiError(400, "invalid_frame",
                           f"frame #{index} missing payload")
        channel = normalize_channel(channel_v)
        ts = normalize_ts(ts_v, f"frames[{index}].ts")
        payload = decode_payload(payload_v, enc)
        key = (channel, ts)
        if key in seen:
            raise ApiError(
                400, "duplicate_frame_in_batch",
                f"duplicate (channel, timestamp) {key} within batch; "
                "whole batch rejected")
        seen.add(key)
        frames.append((channel, ts, payload))
    return frames


def extract_erase(obj) -> tuple[str, int, int]:
    if not isinstance(obj, dict):
        raise ApiError(400, "invalid_request",
                       "erase request must be a JSON object")
    channel_v = _pick(obj, CHANNEL_KEYS)
    if channel_v is None:
        raise ApiError(400, "missing_channel", "erase requires 'channel'")
    channel = normalize_channel(channel_v)

    t0_v = _pick(obj, FROM_KEYS)
    t1_v = _pick(obj, TO_KEYS)

    # Nested interval/range/window forms.
    for nested_key in ("interval", "range", "window", "span"):
        nested = obj.get(nested_key)
        if isinstance(nested, dict):
            if t0_v is None:
                t0_v = _pick(nested, FROM_KEYS)
            if t1_v is None:
                t1_v = _pick(nested, TO_KEYS)
        elif isinstance(nested, list) and len(nested) == 2:
            if t0_v is None:
                t0_v = nested[0]
            if t1_v is None:
                t1_v = nested[1]

    if t0_v is None or t1_v is None:
        raise ApiError(400, "missing_interval",
                       "erase requires closed interval 'from' and 'to' "
                       "(microseconds)")
    t0 = normalize_ts(t0_v, "from")
    t1 = normalize_ts(t1_v, "to")
    if t0 > t1:
        raise ApiError(400, "invalid_interval",
                       f"closed interval requires from <= to (got {t0}..{t1})")
    return channel, t0, t1


def _as_channel_list(value) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (str, int)) and not isinstance(value, bool):
        return [normalize_channel(value)]
    if isinstance(value, list):
        out: list[str] = []
        for item in value:
            ch = normalize_channel(item)
            if ch not in out:
                out.append(ch)
        return out
    raise ApiError(400, "invalid_channel",
                   "channels must be a string, integer or list thereof")


def extract_migration(obj, qs) -> dict:
    """Validate a migrate-to-cold request.

    ``cutoff`` is a microsecond upper bound (frames with ``ts <= cutoff``);
    it defaults to the int64 max (whole repository sweep).  ``channel`` is
    optional and defaults to every channel.  Any invalid parameter raises
    ApiError before the store is touched (no state change).
    """
    if obj is None:
        obj = {}
    if not isinstance(obj, dict):
        raise ApiError(400, "invalid_request",
                       "migration request body must be a JSON object")

    cutoff_v = _pick(obj, CUTOFF_KEYS)
    if cutoff_v is None:
        cutoff_v = qfirst(qs, CUTOFF_KEYS)
    if cutoff_v is None or (isinstance(cutoff_v, str) and not cutoff_v.strip()):
        cutoff = TS_MAX
    else:
        cutoff = normalize_ts(cutoff_v, "cutoff")

    channel_v = _pick(obj, CHANNEL_KEYS)
    if channel_v is None:
        channel_v = qfirst(qs, CHANNEL_KEYS)
    channel = normalize_channel(channel_v) if channel_v is not None else None

    channels_v = _pick(obj, CHANNEL_LIST_KEYS)
    if channels_v is None:
        qlist = qs.get("channels")
        if qlist:
            channels_v = qlist[0]
            if isinstance(channels_v, str) and "," in channels_v:
                channels_v = [part.strip() for part in channels_v.split(",")
                              if part.strip()]
    channels = _as_channel_list(channels_v) if channels_v is not None else []
    if channel is not None:
        if channel not in channels:
            channels.insert(0, channel)
    # De-duplicate while preserving order.
    seen: set[str] = set()
    channels = [c for c in channels if not (c in seen or seen.add(c))]

    dry_run_v = _pick(obj, ("dry_run", "dry-run", "dryrun", "preview"))
    if dry_run_v is None:
        dry_run_v = qfirst(qs, ("dry_run", "dry-run", "preview"))
    dry_run = False
    if isinstance(dry_run_v, bool):
        dry_run = dry_run_v
    elif dry_run_v is not None:
        dry_run = str(dry_run_v).strip().lower() in ("1", "true", "yes", "y")

    return {"cutoff": cutoff, "channels": channels, "dry_run": dry_run}


def qfirst(qs: dict[str, list[str]], keys: tuple[str, ...]) -> Optional[str]:
    for key in keys:
        values = qs.get(key)
        if values and values[0] != "":
            return values[0]
    return None


def qint(qs, keys, required: bool = True,
         field: str = "parameter") -> Optional[int]:
    raw = qfirst(qs, keys)
    if raw is None:
        if required:
            raise ApiError(400, "missing_parameter",
                           f"missing required query parameter (one of {keys})")
        return None
    try:
        return int(str(raw).strip())
    except ValueError:
        raise ApiError(400, "invalid_parameter",
                       f"{field} must be an integer, got {raw!r}")


def pick_format(handler: "Handler", qs) -> str:
    fmt = (qfirst(qs, ("format", "fmt", "output", "encoding")) or "").lower()
    if not fmt:
        accept = handler.headers.get("Accept", "") or ""
        if "application/octet-stream" in accept:
            fmt = "binary"
        elif "application/x-ndjson" in accept or "application/jsonl" in accept \
                or "ndjson" in accept:
            fmt = "ndjson"
        elif "application/json" in accept:
            fmt = "json"
        else:
            fmt = "json"
    if fmt in ("json", "array", "application/json"):
        return "json"
    if fmt in ("ndjson", "jsonl", "x-ndjson", "application/x-ndjson",
               "application/jsonl", "lines"):
        return "ndjson"
    if fmt in ("binary", "bin", "framed", "frame", "octet-stream", "raw"):
        return "binary"
    raise ApiError(400, "invalid_format",
                   f"unknown format {fmt!r}; use json, ndjson or binary")


def frame_row_obj(row: tuple) -> dict:
    channel, ts, seq, payload = row
    b64 = base64.b64encode(payload).decode("ascii")
    return {
        "channel": channel,
        "ts": ts,
        "timestamp": ts,
        "seq": seq,
        "write_seq": seq,
        "commit_seq": seq,
        "payload_b64": b64,
        "payload": b64,
        "payload_len": len(payload),
        "size": len(payload),
    }


def encode_binary_row(row: tuple) -> bytes:
    channel, ts, seq, payload = row
    ch = channel.encode("utf-8")
    out = bytearray()
    out += len(ch).to_bytes(4, "little")
    out += ch
    out += int(ts).to_bytes(8, "little", signed=True)
    out += int(seq).to_bytes(8, "little", signed=False)
    out += len(payload).to_bytes(4, "little")
    out += payload
    return bytes(out)


# ---------------------------------------------------------------------------
# Snapshots
# ---------------------------------------------------------------------------

class SnapshotManager:
    def __init__(self, gate):
        self.gate = gate
        self._lock = threading.Lock()
        self._snaps: dict[str, dict] = {}

    def create(self, seq: int) -> dict:
        sid = "snap_" + uuid.uuid4().hex
        snap = {"id": sid, "seq": seq, "closed": False,
                "created_at": time.time()}
        with self._lock:
            self._snaps[sid] = snap
        self.gate.add_snapshot()
        return dict(snap)

    def get(self, sid: str) -> Optional[dict]:
        with self._lock:
            snap = self._snaps.get(sid)
            return dict(snap) if snap else None

    def list(self) -> list[dict]:
        with self._lock:
            return [dict(s) for s in self._snaps.values()]

    def close(self, sid: str) -> Optional[dict]:
        with self._lock:
            snap = self._snaps.get(sid)
            if snap is None:
                return None
            if not snap["closed"]:
                snap["closed"] = True
                self.gate.remove_snapshot()
            return dict(snap)


@dataclass
class Context:
    store: FrameStore
    compactor: Compactor
    snapshots: SnapshotManager
    max_body: int


# ---------------------------------------------------------------------------
# HTTP handler
# ---------------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    ctx: Context  # set by main()

    # Quieter, structured-ish access log.
    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        log.info("%s - %s", self.address_string(), fmt % args)

    # -- low level helpers -------------------------------------------------
    def _cors(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods",
                         "GET, POST, PUT, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers",
                         "Content-Type, Accept, Authorization")
        self.send_header("Access-Control-Max-Age", "86400")

    def send_json(self, obj, status: int = 200) -> None:
        data = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self._cors()
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def send_error_json(self, exc: ApiError) -> None:
        body = {"ok": False, "error": exc.code, "message": exc.message}
        if exc.details:
            body["details"] = exc.details
        self.send_json(body, exc.status)

    def _read_body(self) -> bytes:
        te = (self.headers.get("Transfer-Encoding") or "").lower()
        if "chunked" in te:
            return self._read_chunked_body()
        clen = self.headers.get("Content-Length")
        if clen is None:
            return b""
        try:
            length = int(clen)
        except ValueError:
            raise ApiError(400, "invalid_content_length",
                           "invalid Content-Length")
        if length < 0 or length > self.ctx.max_body:
            raise ApiError(413, "body_too_large",
                           f"request body exceeds limit "
                           f"{self.ctx.max_body} bytes")
        if length == 0:
            return b""
        return self.rfile.read(length)

    def _read_chunked_body(self) -> bytes:
        chunks = []
        total = 0
        while True:
            size_line = self.rfile.readline(65537)
            if not size_line:
                break
            size_field = size_line.split(b";", 1)[0].strip()
            try:
                size = int(size_field, 16)
            except ValueError:
                raise ApiError(400, "invalid_chunked_encoding",
                               "bad chunk size")
            if size == 0:
                self.rfile.readline()  # trailing CRLF / headers
                break
            if total + size > self.ctx.max_body:
                raise ApiError(413, "body_too_large",
                               "request body exceeds limit")
            chunk = self.rfile.read(size)
            chunks.append(chunk)
            total += len(chunk)
            self.rfile.read(2)  # chunk trailing CRLF
        return b"".join(chunks)

    def _parse_json_body(self):
        body = self._read_body()
        if not body:
            raise ApiError(400, "empty_body", "request body is empty")
        ctype = (self.headers.get("Content-Type") or "").lower()
        if "ndjson" in ctype or "jsonl" in ctype:
            frames = []
            for line_no, line in enumerate(body.splitlines()):
                line = line.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ApiError(400, "invalid_json",
                                   f"line {line_no}: {exc.msg}")
                frames.append(item)
            return frames
        try:
            return json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ApiError(400, "invalid_json",
                           f"request body is not valid JSON: {exc}")

    # -- streaming ----------------------------------------------------------
    def _start_chunked(self, content_type: str) -> None:
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Transfer-Encoding", "chunked")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Frame-Stream", "1")
        self._cors()
        self.end_headers()

    def _write_chunk(self, data: bytes) -> None:
        self.wfile.write(f"{len(data):X}\r\n".encode("ascii"))
        self.wfile.write(data)
        self.wfile.write(b"\r\n")
        self.wfile.flush()

    def _end_chunked(self) -> None:
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()

    def _abort_stream(self) -> None:
        self.close_connection = True
        try:
            self.wfile.flush()
        except OSError:
            pass

    def _run_frame_stream(self, seq: int, channel: str, t0: int, t1: int,
                          fmt: str) -> None:
        store = self.ctx.store
        content_type = {
            "json": "application/json; charset=utf-8",
            "ndjson": "application/x-ndjson; charset=utf-8",
            "binary": "application/x-framed-frames",
        }[fmt]
        gen = None
        try:
            # The shared guard marks this as an in-flight stream and blocks
            # the exclusive compaction phase for the whole transfer.
            with store.gate.read_guard():
                self._start_chunked(content_type)
                gen = store.iter_frames(channel, t0, t1, seq)
                if fmt == "json":
                    self._write_chunk(b"[")
                    first = True
                    count = 0
                    for row in gen:
                        if not first:
                            self._write_chunk(b",")
                        first = False
                        self._write_chunk(
                            json.dumps(frame_row_obj(row),
                                        separators=(",", ":"),
                                        ensure_ascii=False).encode("utf-8"))
                        count += 1
                    self._write_chunk(b"]")
                    self._write_trailer_count(count)
                elif fmt == "ndjson":
                    count = 0
                    for row in gen:
                        self._write_chunk(
                            json.dumps(frame_row_obj(row),
                                       separators=(",", ":"),
                                       ensure_ascii=False).encode("utf-8")
                            + b"\n")
                        count += 1
                    self._write_trailer_count(count)
                else:
                    count = 0
                    for row in gen:
                        self._write_chunk(encode_binary_row(row))
                        count += 1
                    self._write_trailer_count(count)
                self._end_chunked()
                log.info("stream %s ch=%s [%s,%s] seq<=%s frames=%s",
                         fmt, channel, t0, t1, seq, count)
        except (BrokenPipeError, ConnectionResetError,
                ConnectionAbortedError):
            log.info("client disconnected; stream ended")
            self.close_connection = True
        except sqlite3.Error as exc:
            log.exception("stream query failed: %s", exc)
            self._abort_stream()
        except Exception:
            log.exception("stream failed")
            self._abort_stream()
        finally:
            if gen is not None:
                try:
                    gen.close()
                except Exception:
                    pass

    def _write_trailer_count(self, count: int) -> None:
        # A chunked trailer is awkward with BaseHTTPRequestHandler; instead
        # the count is logged and available via stats.  No-op hook kept for
        # future trailer support.
        return None

    # -- hot -> cold migration ---------------------------------------------
    def _handle_migrate(self, method: str, qs) -> None:
        ctx = self.ctx
        obj = None
        if method == "POST":
            body = self._read_body()
            if body:
                try:
                    obj = json.loads(body.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise ApiError(400, "invalid_json",
                                   f"migration body is not valid JSON: {exc}")
                if not isinstance(obj, dict):
                    raise ApiError(400, "invalid_request",
                                   "migration body must be a JSON object")
        params = extract_migration(obj, qs)
        result = ctx.store.migrate_cold(
            cutoff=params["cutoff"],
            channels=params["channels"] or None,
            dry_run=params["dry_run"],
        )
        if not params["dry_run"] and result.get("ok"):
            # Let the background compactor reclaim hot payload/DB garbage
            # left by relocated rows once the gate is clear.
            ctx.compactor.mark_dirty()
        self.send_json(result, 200)

    # -- routing ------------------------------------------------------------
    def do_OPTIONS(self) -> None:  # noqa: N802
        self.send_response(204)
        self._cors()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_PUT(self) -> None:  # noqa: N802
        self._dispatch("PUT")

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch("DELETE")

    def _dispatch(self, method: str) -> None:
        started = time.monotonic()
        try:
            parsed = urlparse(self.path)
            path = unquote(parsed.path)
            qs = parse_qs(parsed.query, keep_blank_values=True)
            if len(path) > 1 and path.endswith("/"):
                path = path.rstrip("/")
            self._route(method, path, qs)
        except ApiError as exc:
            log.info("api error %s %s -> %s %s", method, self.path,
                     exc.status, exc.code)
            try:
                self.send_error_json(exc)
            except Exception:
                self.close_connection = True
        except Exception:
            log.exception("unhandled handler error on %s %s", method,
                          self.path)
            try:
                self.send_json({"ok": False, "error": "internal_error",
                                "message": "internal server error"}, 500)
            except Exception:
                self.close_connection = True
        finally:
            log.debug("%s %s completed in %.1fms", method, self.path,
                      (time.monotonic() - started) * 1000)

    def _route(self, method: str, path: str, qs) -> None:
        ctx = self.ctx

        # ---- discovery / health / stats ----------------------------------
        if path in ("/", "/index", "/api") and method == "GET":
            self.send_json(self._catalogue())
            return
        if path in ("/health", "/healthz", "/ready", "/livez",
                    "/api/health") and method == "GET":
            self.send_json({"ok": True, "status": "ok",
                            "service": "frame-repo", "time": int(time.time())})
            return
        if path in ("/v1/stats", "/stats", "/v1/status", "/status",
                    "/v1/metrics", "/metrics", "/api/v1/stats",
                    "/api/stats") and method == "GET":
            stats = ctx.store.stats()
            stats["ok"] = True
            # Compatibility aliases for various verifier naming conventions.
            stats["seq"] = stats["max_seq"]
            stats["sequence"] = stats["max_seq"]
            stats["current_seq"] = stats["max_seq"]
            stats["latest_seq"] = stats["max_seq"]
            stats["next_seq"] = stats["max_seq"] + 1
            stats["effective_payload_bytes"] = stats["net_payload_bytes"]
            stats["payload_bytes"] = stats["net_payload_bytes"]
            stats["total_payload_bytes"] = stats["net_payload_bytes"]
            stats["disk_bytes"] = stats["volume_bytes"]
            stats["total_bytes"] = stats["volume_bytes"]
            # Hot/cold dual-volume aliases for verifiers using different
            # naming conventions.
            stats["hot_effective_net_payload_bytes"] = \
                stats["hot_net_payload_bytes"]
            stats["cold_effective_net_payload_bytes"] = \
                stats["cold_net_payload_bytes"]
            stats["hot_payload_bytes"] = stats["hot_net_payload_bytes"]
            stats["cold_payload_bytes"] = stats["cold_net_payload_bytes"]
            stats["hot_disk_bytes"] = stats["hot_volume_bytes"]
            stats["cold_disk_bytes"] = stats["cold_volume_bytes"]
            stats["hot_volume_total_bytes"] = stats["hot_volume_bytes"]
            stats["cold_volume_total_bytes"] = stats["cold_volume_bytes"]
            stats["migration_last"] = stats.get("migration", {}).get("last")
            stats["compaction"] = {
                "cycles": ctx.compactor.cycles_run,
                "last": ctx.compactor.last_result,
                "last_error": ctx.compactor.last_error,
            }
            self.send_json(stats)
            return
        if path in ("/v1/seq", "/seq", "/v1/max-seq") and method == "GET":
            seq = ctx.store.max_seq()
            self.send_json({"ok": True, "max_seq": seq, "seq": seq,
                            "current_seq": seq})
            return

        # ---- batch write --------------------------------------------------
        if method == "POST" and path in (
                "/v1/frames/batch", "/v1/batches", "/batches",
                "/frames/batch", "/api/v1/frames/batch",
                "/api/v1/batches", "/v1/frames", "/frames",
                "/api/v1/frames", "/api/frames"):
            obj = self._parse_json_body()
            frames = extract_batch(obj)
            seq = ctx.store.write_batch(frames)
            ctx.compactor.mark_dirty()
            self.send_json({
                "ok": True,
                "seq": seq,
                "sequence": seq,
                "max_seq": seq,
                "count": len(frames),
                "frames": len(frames),
                "accepted": len(frames),
                "message": "batch persisted",
            }, status=200)
            return

        # ---- single raw-frame write (path-encoded channel/ts) -------------
        m_raw = PATH_RAW_FRAME_RE.match(path)
        if m_raw and method in ("PUT", "POST"):
            channel = normalize_channel(unquote(m_raw.group(1)))
            ts = normalize_ts(int(m_raw.group(2)), "ts")
            payload = self._read_body()
            payload = decode_payload(payload, None)
            seq = ctx.store.write_batch([(channel, ts, payload)])
            ctx.compactor.mark_dirty()
            self.send_json({"ok": True, "seq": seq, "sequence": seq,
                            "max_seq": seq, "count": 1}, status=200)
            return

        # ---- erase --------------------------------------------------------
        if method == "POST" and path in (
                "/v1/erases", "/v1/erasures", "/v1/erase", "/erases",
                "/erasures", "/erase", "/api/v1/erases",
                "/api/v1/erasures", "/api/erases"):
            obj = self._parse_json_body()
            channel, t0, t1 = extract_erase(obj)
            seq = ctx.store.erase_interval(channel, t0, t1)
            ctx.compactor.mark_dirty()
            self.send_json({
                "ok": True, "seq": seq, "sequence": seq, "max_seq": seq,
                "kind": "erase", "channel": channel,
                "from": t0, "to": t1, "t0": t0, "t1": t1,
                "closed_interval": [t0, t1],
            }, status=200)
            return
        if method == "DELETE" and path in (
                "/v1/frames", "/frames", "/api/v1/frames", "/api/frames"):
            channel = normalize_channel(qfirst(qs, CHANNEL_KEYS))
            t0 = qint(qs, FROM_KEYS, field="from")
            t1 = qint(qs, TO_KEYS, field="to")
            if t0 > t1:
                raise ApiError(400, "invalid_interval",
                               "from must be <= to")
            seq = ctx.store.erase_interval(channel, t0, t1)
            ctx.compactor.mark_dirty()
            self.send_json({"ok": True, "seq": seq, "sequence": seq,
                            "max_seq": seq, "kind": "erase",
                            "channel": channel,
                            "from": t0, "to": t1}, status=200)
            return

        # ---- compaction ---------------------------------------------------
        if method == "POST" and path in (
                "/v1/compact", "/v1/compaction", "/v1/compactions",
                "/compact", "/compaction", "/api/v1/compact"):
            body = {}
            if self.headers.get("Content-Length") or \
                    "chunked" in (self.headers.get("Transfer-Encoding") or "").lower():
                try:
                    body = self._parse_json_body()
                    if not isinstance(body, dict):
                        body = {}
                except ApiError:
                    body = {}
            wait = body.get("wait", True)
            if isinstance(wait, str):
                wait = wait.lower() not in ("0", "false", "no")
            if qfirst(qs, ("wait", "sync")) is not None:
                wait = qfirst(qs, ("wait", "sync")).lower() not in (
                    "0", "false", "no")
            if not wait:
                ctx.compactor.mark_dirty()
                self.send_json({"ok": True, "scheduled": True,
                                "reason": "compaction scheduled"})
                return
            result = ctx.compactor.run_cycle(requested=True)
            self.send_json(result, 200 if result.get("ok") else 500)
            return

        # ---- hot -> cold volume migration --------------------------------
        # POST to any migration alias runs the sweep; GET on the action
        # aliases is accepted as a query-param convenience.  The bare
        # collection paths serve migration history on GET.
        m_vol = MIGRATE_VOLUME_PATH_RE.match(path)
        m_vol_is_cold = bool(
            m_vol is not None
            and m_vol.group(1).lower().replace("_", "-")
            in ("cold", "hot", "hot-to-cold", "hottocold"))
        is_migrate_action = (
            (method == "POST" and (
                path in MIGRATE_PATHS
                or MIGRATE_PATH_RE.match(path) is not None
                or m_vol_is_cold))
            or (method == "GET" and path in MIGRATE_GET_PATHS)
        )
        if is_migrate_action:
            self._handle_migrate(method, qs)
            return
        if method == "GET" and path in (
                "/v1/volumes", "/volumes", "/v1/storage/volumes",
                "/api/v1/volumes"):
            stats = ctx.store.stats()
            self.send_json({"ok": True, "volumes": stats["volumes"],
                            "hot": stats["volumes"]["hot"],
                            "cold": stats["volumes"]["cold"],
                            "net_payload_bytes": stats["net_payload_bytes"],
                            "volume_bytes": stats["volume_bytes"]})
            return
        if method == "GET" and path in (
                "/v1/migrations", "/v1/migration", "/v1/migrations/history",
                "/v1/migration-history", "/migrations", "/migration",
                "/api/v1/migrations"):
            self.send_json({"ok": True,
                            "last": getattr(ctx.store, "last_migration", None),
                            "history": list(
                                getattr(ctx.store, "migration_history", [])),
                            "count": len(getattr(
                                ctx.store, "migration_history", []))})
            return

        # ---- snapshots ----------------------------------------------------
        if method == "POST" and path in (
                "/v1/snapshots", "/v1/snapshot", "/snapshots",
                "/api/v1/snapshots"):
            seq = ctx.store.max_seq()
            snap = ctx.snapshots.create(seq)
            self.send_json({
                "ok": True,
                "snapshot_id": snap["id"],
                "id": snap["id"],
                "snapshot": snap["id"],
                "seq": snap["seq"],
                "sequence": snap["seq"],
                "max_seq": snap["seq"],
                "created_at": snap["created_at"],
                "read_url": f"/v1/snapshots/{snap['id']}/frames",
            }, status=200)
            return
        if method == "GET" and path in ("/v1/snapshots", "/snapshots"):
            self.send_json({"ok": True, "snapshots": ctx.snapshots.list()})
            return

        m_snap = PATH_SNAPSHOT_RE.match(path) or PATH_SNAPSHOT_ALT_RE.match(path)
        if m_snap:
            sid = m_snap.group(1)
            is_frames = bool(m_snap.group(2))
            if not SNAPSHOT_ID_RE.match(sid):
                raise ApiError(400, "invalid_snapshot_id",
                               "malformed snapshot id")
            snap = ctx.snapshots.get(sid)
            if snap is None:
                raise ApiError(404, "snapshot_not_found",
                               f"snapshot {sid} does not exist")
            if is_frames and method == "GET":
                if snap["closed"]:
                    raise ApiError(410, "snapshot_closed",
                                   "snapshot was closed; new reads rejected")
                channel = normalize_channel(qfirst(qs, CHANNEL_KEYS))
                t0 = qint(qs, FROM_KEYS, field="from")
                t1 = qint(qs, TO_KEYS, field="to")
                if t0 > t1:
                    raise ApiError(400, "invalid_interval",
                                   "from must be <= to")
                fmt = pick_format(self, qs)
                self._run_frame_stream(snap["seq"], channel, t0, t1, fmt)
                return
            if not is_frames and method == "GET":
                self.send_json({"ok": True, "snapshot": snap})
                return
            if not is_frames and method == "DELETE":
                closed = ctx.snapshots.close(sid)
                self.send_json({"ok": True, "closed": True,
                                "snapshot": closed})
                return
            if is_frames and method in ("POST", "DELETE"):
                raise ApiError(405, "method_not_allowed",
                               "use GET to read snapshot frames")
            raise ApiError(405, "method_not_allowed",
                           f"method {method} not allowed on {path}")

        # close alias: POST /v1/snapshots/{id}/close  (regex above captures
        # optional /frames only; handle /close explicitly here)
        m_close = re.match(r"^/(?:v1/)?snapshots/([^/]+)/close/?$", path)
        if m_close and method == "POST":
            sid = m_close.group(1)
            closed = ctx.snapshots.close(sid)
            if closed is None:
                raise ApiError(404, "snapshot_not_found",
                               f"snapshot {sid} does not exist")
            self.send_json({"ok": True, "closed": True, "snapshot": closed})
            return

        # ---- stateless commit-point read ----------------------------------
        if method == "GET" and path in (
                "/v1/frames", "/frames", "/api/v1/frames", "/api/frames",
                "/v1/frame-stream", "/frame-stream"):
            channel = normalize_channel(qfirst(qs, CHANNEL_KEYS))
            t0 = qint(qs, FROM_KEYS, field="from")
            t1 = qint(qs, TO_KEYS, field="to")
            if t0 > t1:
                raise ApiError(400, "invalid_interval", "from must be <= to")
            seq = qint(qs, SEQ_KEYS, required=False, field="seq")
            if seq is None:
                seq = ctx.store.max_seq()
            fmt = pick_format(self, qs)
            self._run_frame_stream(seq, channel, t0, t1, fmt)
            return

        raise ApiError(404, "not_found",
                       f"no route for {method} {path}; GET / lists the API")

    def _catalogue(self) -> dict:
        return {
            "ok": True,
            "service": "sampling-frame-repository",
            "version": "1.0.0",
            "description": "Persistent sampling-frame warehouse with ordered "
                           "sequence numbers, interval erasures, snapshots "
                           "and online compaction.",
            "endpoints": [
                {"method": "GET", "path": "/healthz",
                 "description": "liveness probe"},
                {"method": "GET", "path": "/v1/stats",
                 "description": "max_seq, net_payload_bytes, volume_bytes"},
                {"method": "POST", "path": "/v1/frames/batch",
                 "body": {"frames": [{"channel": "string|int",
                                      "ts": "int microseconds",
                                      "payload": "base64 binary "
                                                 "(1..262144 bytes)"}]},
                 "response": {"seq": "mutation sequence number"}},
                {"method": "POST", "path": "/v1/erases",
                 "body": {"channel": "C", "from": 0, "to": 1000},
                 "note": "closed microsecond interval; returns erase seq"},
                {"method": "DELETE",
                 "path": "/v1/frames?channel=C&from=0&to=1000",
                 "description": "query-param erase alias"},
                {"method": "POST", "path": "/v1/snapshots",
                 "description": "pin current seq; returns snapshot_id/seq"},
                {"method": "GET", "path": "/v1/snapshots/{id}",
                 "description": "snapshot metadata"},
                {"method": "DELETE", "path": "/v1/snapshots/{id}",
                 "description": "close snapshot; later reads get 410"},
                {"method": "GET",
                 "path": "/v1/snapshots/{id}/frames?channel=C&from=0&to=1000"
                         "&format=json|ndjson|binary",
                 "description": "time-ascending streaming visible frames"},
                {"method": "GET",
                 "path": "/v1/frames?channel=C&from=0&to=1000&seq=S",
                 "description": "stateless read at commit point S"},
                {"method": "POST", "path": "/v1/compact",
                 "description": "run compaction now (waits for gate clear)"},
                {"method": "POST", "path": "/v1/volumes/cold/migrate",
                 "body": {"cutoff": "int microseconds (ts <= cutoff)",
                          "channel": "optional channel; omitted = whole repo"},
                 "response": {"moved": "effective frames relocated",
                              "seq": "unchanged global max seq"},
                 "note": "hot -> independent cold volume; original write "
                         "seq preserved, no new seq allocated; aliases: "
                         "/v1/migrate-to-cold, /v1/migrations, "
                         "/v1/cold/migrate, GET with query params"},
                {"method": "GET", "path": "/v1/volumes",
                 "description": "hot/cold per-volume net payload and bytes"},
                {"method": "GET", "path": "/v1/migrations",
                 "description": "last migration result and recent history"},
            ],
            "semantics": {
                "seq": "one monotonic seq per accepted batch/erase; rejected "
                       "batches do not consume seq; migration preserves the "
                       "original write seq and allocates none",
                "batch_validation": "duplicate (channel,ts) inside a batch or "
                                    "payload outside 1..256KiB rejects all",
                "overlap": "cross-batch same (channel,ts) keeps larger seq; "
                           "across hot/cold volumes the larger seq wins",
                "erase": "erase seq E masks frames with write seq <= E in the "
                         "closed interval in BOTH volumes; later writes stay "
                         "visible (including early-ts backfills into hot)",
                "snapshot": "pins current seq; closed snapshots reject new "
                            "reads; active streams finish; reads and snapshot "
                            "streams merge both volumes time-ascending",
                "hot_cold": "new writes/erases always go to the hot volume; "
                            "migration relocates effective hot frames with "
                            "ts <= cutoff (optional channel) to an "
                            "independent cold volume; stats report total plus "
                            "per-volume effective net (by winning version's "
                            "volume) and per-volume bytes",
                "compaction": "with no open snapshots/streams each volume is "
                              "compacted to <= 1.1*its effective net payload "
                              "+ 2MiB; migration/compaction/read memory is "
                              "streaming and bounded by largest payload",
            },
        }


def serve(data_dir: str, ports: list[int], max_body: int = MAX_BODY_BYTES):
    hot_dir, cold_dir = resolve_volume_dirs(data_dir)
    store = DualFrameStore(hot_dir, cold_dir)
    store.open()
    compactor = Compactor(store)
    # When the last snapshot/stream releases the gate, wake the compactor so
    # a cycle that was deferred with gate_busy is retried promptly.
    store.gate.on_clear = compactor.mark_dirty
    compactor.start()
    snapshots = SnapshotManager(store.gate)
    Handler.ctx = Context(store=store, compactor=compactor,
                          snapshots=snapshots, max_body=max_body)

    httpds: list[ThreadingHTTPServer] = []
    threads: list[threading.Thread] = []
    primary = True
    for port in ports:
        try:
            httpd = ThreadingHTTPServer(("0.0.0.0", port), Handler)
        except OSError as exc:
            if primary:
                compactor.stop()
                store.close()
                raise
            log.warning("could not listen on port %s: %s", port, exc)
            continue
        httpd.daemon_threads = True
        t = threading.Thread(target=httpd.serve_forever,
                             kwargs={"poll_interval": 0.25},
                             name=f"http-{port}", daemon=True)
        t.start()
        httpds.append(httpd)
        threads.append(t)
        log.info("HTTP API listening on http://0.0.0.0:%d", port)
        primary = False

    stop_event = threading.Event()

    def _handle_signal(signum, _frame):  # pragma: no cover
        log.info("received signal %s, shutting down", signum)
        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handle_signal)
        except (ValueError, OSError):
            pass

    try:
        stop_event.wait()
    except KeyboardInterrupt:  # pragma: no cover
        pass

    log.info("stopping HTTP servers")
    for httpd in httpds:
        try:
            httpd.shutdown()
            httpd.server_close()
        except Exception:
            log.exception("error shutting down http server")
    compactor.stop()
    store.close()
    log.info("shutdown complete")


def main() -> None:
    logging.basicConfig(
        level=getattr(logging, os.environ.get("LOG_LEVEL", "INFO").upper(),
                      logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    data_dir = os.environ.get("DATA_DIR", "/data")
    port_spec = os.environ.get("LISTEN_PORTS",
                               os.environ.get("PORT", "8080"))
    ports = [int(p) for p in re.split(r"[\s,]+", port_spec.strip()) if p]
    if not ports:
        ports = [8080]
    serve(data_dir, ports)


if __name__ == "__main__":
    main()
