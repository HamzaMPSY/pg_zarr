"""Deterministic anonymous HTTP object server for Zarr FDW integration tests."""

from __future__ import annotations

from collections import Counter
import gzip
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import struct
import threading
import time
from urllib.parse import unquote, urlsplit


HOST = "127.0.0.1"
PORT = 8787
FIXTURE_ROOT = Path(os.environ.get("ZARR_HTTP_FIXTURE_ROOT", "/fixtures")).resolve()
FIXTURES = {"e2e.zarr", "e2e-v3.zarr", "e2e-ome-v3.zarr"}
MODES = {
    "anonymous_only",
    "bad_content_range",
    "coord_ambiguous",
    "coord_bad_attrs",
    "coord_bad_shape",
    "coord_overlap",
    "coord_stall",
    "deny_all",
    "mutate_shard",
    "no_etag",
    "oversize_metadata",
    "plain",
    "prefetch_spatial",
    "prefetch_stall",
    "prefetch_time",
    "range_200",
    "redirect_chunk",
    "split_time",
    "split_time_duplicate",
    "split_time_fill",
    "split_time_no_fill",
    "split_time_overflow",
    "split_time_short",
    "split_time_stall",
    "split_time_values",
    "split_time_values_bad",
    "split_time_values_big",
    "split_time_values_fill",
    "split_time_values_pair",
    "split_time_values_stall",
    "stall_chunk",
}
PAIRED_KEYS = {
    "prefetch_spatial": ("nested/raw/0.0.0", "nested/raw/0.1.0"),
    "prefetch_time": ("nested/raw/0.0.0", "nested/raw/1.0.0"),
    "coord_overlap": ("nested/time/.zarray", "nested/y/.zarray"),
    "split_time_values_pair": ("nested/time/1", "nested/y/0"),
    "split_time_values_bad": ("nested/time/1", "nested/y/0"),
}
CASE_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")
FORBIDDEN_HEADERS = ("Authorization", "Proxy-Authorization", "Cookie", "Referer")
OVERSIZE_METADATA_BYTES = 1024 * 1024 + 1


class CaseStats:
    def __init__(self) -> None:
        self.object_gets = 0
        self.redirect_sink_gets = 0
        self.proxy_sink_gets = 0
        self.forbidden_header_gets = 0
        self.paths: Counter[str] = Counter()
        self.ranges: Counter[str] = Counter()
        self.if_matches: Counter[str] = Counter()
        self.accept_encodings: Counter[str] = Counter()
        self.first_arrived = threading.Event()
        self.second_sent = threading.Event()

    def as_dict(self) -> dict[str, object]:
        return {
            "object_gets": self.object_gets,
            "redirect_sink_gets": self.redirect_sink_gets,
            "proxy_sink_gets": self.proxy_sink_gets,
            "forbidden_header_gets": self.forbidden_header_gets,
            "paths": dict(sorted(self.paths.items())),
            "ranges": dict(sorted(self.ranges.items())),
            "if_matches": dict(sorted(self.if_matches.items())),
            "accept_encodings": dict(sorted(self.accept_encodings.items())),
        }


STATS: dict[str, CaseStats] = {}
STATS_LOCK = threading.Lock()


def increment(case: str, field: str) -> None:
    with STATS_LOCK:
        stats = STATS.setdefault(case, CaseStats())
        setattr(stats, field, getattr(stats, field) + 1)


def record_object_request(
    case: str,
    object_key: str,
    range_header: str | None,
    if_match: str | None,
    accept_encoding: str | None,
    forbidden: bool,
) -> int:
    with STATS_LOCK:
        stats = STATS.setdefault(case, CaseStats())
        stats.object_gets += 1
        stats.paths[object_key] += 1
        if range_header is not None:
            stats.ranges[range_header] += 1
        if if_match is not None:
            stats.if_matches[if_match] += 1
        stats.accept_encodings[accept_encoding or "<absent>"] += 1
        if forbidden:
            stats.forbidden_header_gets += 1
        return stats.paths[object_key]


def decode_segments(path: str) -> list[str] | None:
    try:
        decoded = unquote(path, errors="strict")
    except UnicodeError:
        return None
    if "\x00" in decoded or "\\" in decoded:
        return None
    segments = [segment for segment in decoded.split("/") if segment]
    if any(segment in {".", ".."} for segment in segments):
        return None
    return segments


def fixture_object(
    fixture: str, object_segments: list[str], *, split_time: bool, split_data: bool
) -> tuple[Path, str] | None:
    if fixture not in FIXTURES or not object_segments:
        return None
    key = "/".join(object_segments)
    if split_time and key == "nested/time/1":
        object_segments = ["nested", "time", "0"]
    if split_data and key == "nested/raw/1.0.0":
        object_segments = ["nested", "raw", "0.0.0"]
    fixture_root = (FIXTURE_ROOT / fixture).resolve()
    candidate = fixture_root.joinpath(*object_segments).resolve(strict=False)
    try:
        candidate.relative_to(fixture_root)
    except ValueError:
        return None
    return candidate, key


def value_axis_metadata(axis: str, mode: str, meta: dict) -> dict:
    meta["chunks"] = [1] if axis == "time" else meta["shape"]
    if axis == "time" and mode == "split_time_values_fill":
        meta["fill_value"] = 7200.0
    if mode == "split_time_values_stall":
        meta["compressor"] = {"id": "gzip", "level": 1}
    return meta


def parse_range(value: str, total: int) -> tuple[int, int] | None:
    if not value.startswith("bytes=") or "," in value:
        return None
    spec = value[6:]
    if spec.startswith("-"):
        length_text = spec[1:]
        if not length_text.isdigit():
            return None
        length = int(length_text)
        if length <= 0 or total <= 0:
            return None
        length = min(length, total)
        return total - length, total - 1
    if "-" not in spec:
        return None
    start_text, end_text = spec.split("-", 1)
    if not start_text.isdigit() or not end_text.isdigit():
        return None
    start = int(start_text)
    end = int(end_text)
    if start > end or start >= total or end >= total:
        return None
    return start, end


class ZarrHttpServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def handle(self) -> None:
        # Timeout and oversize tests intentionally abandon the connection.
        try:
            super().handle()
        except (ConnectionResetError, BrokenPipeError):
            pass

    def log_message(self, _format: str, *_args: object) -> None:
        return

    def send_empty(self, status: int, **headers: str) -> None:
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name.replace("_", "-"), value)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def send_json(self, value: object) -> None:
        body = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urlsplit(self.path)
        segments = decode_segments(parsed.path)
        if segments is None:
            self.send_empty(400)
            return
        if segments == ["__health"] and not parsed.query:
            self.send_empty(200)
            return
        if len(segments) == 2 and segments[0] == "__stats" and not parsed.query:
            case = segments[1]
            if not CASE_PATTERN.fullmatch(case):
                self.send_empty(400)
                return
            with STATS_LOCK:
                value = STATS.setdefault(case, CaseStats()).as_dict()
            self.send_json(value)
            return
        if len(segments) == 2 and segments[0] == "__sink" and not parsed.query:
            case = segments[1]
            if not CASE_PATTERN.fullmatch(case):
                self.send_empty(400)
                return
            increment(case, "redirect_sink_gets")
            self.send_empty(418)
            return
        if len(segments) == 2 and segments[0] == "__proxy" and not parsed.query:
            case = segments[1]
            if not CASE_PATTERN.fullmatch(case):
                self.send_empty(400)
                return
            increment(case, "proxy_sink_gets")
            self.send_empty(502)
            return
        if len(segments) < 5 or segments[0] != "stores" or parsed.query:
            self.send_empty(404)
            return

        case, mode, fixture = segments[1:4]
        if not CASE_PATTERN.fullmatch(case) or mode not in MODES:
            self.send_empty(404)
            return
        split_time = fixture == "e2e.zarr" and mode.startswith("split_time")
        split_data = fixture == "e2e.zarr" and mode == "prefetch_time"
        resolved = fixture_object(
            fixture, segments[4:], split_time=split_time, split_data=split_data
        )
        if resolved is None:
            self.send_empty(400)
            return
        path, object_key = resolved
        range_header = self.headers.get("Range")
        if_match = self.headers.get("If-Match")
        accept_encoding = self.headers.get("Accept-Encoding")
        forbidden = any(self.headers.get(name) is not None for name in FORBIDDEN_HEADERS)
        if mode == "anonymous_only" and accept_encoding != "identity":
            forbidden = True
        attempt = record_object_request(
            case,
            object_key,
            range_header,
            if_match,
            accept_encoding,
            forbidden,
        )

        if mode == "deny_all":
            self.send_empty(503)
            return
        if mode == "coord_stall" and object_key.startswith(
            ("nested/time/", "nested/y/", "nested/x/")
        ):
            # Hold even the normally absent v3 markers until cancellation.
            time.sleep(5)
        if mode == "coord_ambiguous" and object_key == "nested/time/zarr.json":
            self.send_json({})
            return
        if mode in {"coord_bad_attrs", "coord_bad_shape"} and object_key == "nested/y/.zarray":
            # A later transport failure must not hide invalid time metadata.
            self.send_empty(403)
            return
        if mode == "anonymous_only" and forbidden:
            self.send_empty(400)
            return
        if mode == "redirect_chunk" and object_key == "nested/raw/0.0.0":
            self.send_empty(
                302,
                Location=f"http://127.0.0.1:{PORT}/__sink/{case}",
            )
            return
        if mode == "oversize_metadata" and object_key == "nested/raw/.zarray":
            self.send_response(200)
            self.send_header("Content-Length", str(OVERSIZE_METADATA_BYTES))
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            return
        compact = split_time and mode.startswith("split_time_values")
        if compact and object_key == ".zmetadata":
            root = path.parent
            docs = {
                item.relative_to(root).as_posix(): json.loads(item.read_bytes())
                for item in root.rglob(".z*")
                if item.name in {".zarray", ".zattrs", ".zgroup"}
            }
            for axis in ("time", "y", "x"):
                key = f"nested/{axis}/.zarray"
                docs[key] = value_axis_metadata(axis, mode, docs[key])
            self.send_json({"zarr_consolidated_format": 1, "metadata": docs})
            return
        if not path.is_file():
            self.send_empty(404)
            return

        body = path.read_bytes()
        if object_key == "nested/time/.zattrs":
            if mode == "coord_overlap" and attempt > 1:
                body = body.replace(b"milliseconds since", b"seconds since")
            elif mode == "coord_bad_attrs":
                body = b"[]"
        if mode == "coord_bad_shape" and object_key == "nested/time/.zarray":
            body = json.dumps({**json.loads(body), "shape": [3]}).encode()
        if split_time:
            # Expose the two little-endian f64 timestamps as separate objects.
            missing = mode in {"split_time_fill", "split_time_no_fill", "split_time_values_fill"}
            if object_key == "nested/time/.zarray":
                meta = {**json.loads(body), "chunks": [1]}
                if missing:
                    meta["fill_value"] = None if mode == "split_time_no_fill" else 7200.0
                body = json.dumps(meta).encode()
            elif object_key == "nested/time/0":
                body = body[:8]
            elif object_key == "nested/time/1":
                if missing:
                    self.send_empty(404)
                    return
                body = body[8:]
                if mode == "split_time_duplicate":
                    body = struct.pack("<d", 0.0)
                elif mode in {"split_time_short", "split_time_values_bad"}:
                    body = body[:-1]
                elif mode == "split_time_values_big":
                    body += b"x"
                elif mode == "split_time_overflow":
                    body = struct.pack("<d", 1e30)
        stall_values = False
        if compact:
            # Give each horizontal axis one full object, without edge padding.
            packed = mode == "split_time_values_stall"
            if object_key in {"nested/x/.zarray", "nested/y/.zarray", "nested/time/.zarray"}:
                body = json.dumps(value_axis_metadata(path.parent.name, mode, json.loads(body))).encode()
            if object_key in {"nested/x/0", "nested/y/0"}:
                cells = 6 if object_key == "nested/x/0" else 5
                body = (body + path.with_name("1").read_bytes())[: cells * 8]
            if packed and object_key in {"nested/x/0", "nested/y/0", "nested/time/0", "nested/time/1"}:
                body = gzip.compress(body, compresslevel=1, mtime=0)
                # The same-session retry starts with fresh metadata.
                with STATS_LOCK:
                    paths = STATS[case].paths
                    stall_values = paths[".zmetadata"] + paths["nested/time/.zarray"] == 1
        if split_data:
            # Two 3x4 float32 planes in one spatial window.
            if object_key == "nested/raw/.zarray":
                body = json.dumps({**json.loads(body), "chunks": [1, 3, 4]}).encode()
            elif object_key == "nested/raw/0.0.0":
                body = body[:48]
            elif object_key == "nested/raw/1.0.0":
                body = body[48:]
        stall_data = mode == "prefetch_stall" and object_key.startswith("nested/raw/0.")
        if mode == "prefetch_stall" and object_key == "nested/raw/.zarray":
            meta = {**json.loads(body), "compressor": {"id": "gzip", "level": 1}}
            body = json.dumps(meta).encode()
        if stall_data:
            body = gzip.compress(body, compresslevel=1, mtime=0)
        etag = f'"{sha256(body).hexdigest()}"'
        if (
            stall_data
            or stall_values
            or (mode == "stall_chunk" and object_key == "nested/raw/0.0.0")
            or (mode == "split_time_stall" and object_key == "nested/time/1")
        ):
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", etag)
            self.end_headers()
            self.wfile.flush()
            time.sleep(5)
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass
            return

        if mode == "mutate_shard" and range_header is not None:
            if range_header.startswith("bytes=-"):
                etag = '"generation-a"'
            elif if_match == '"generation-a"':
                self.send_empty(412)
                return

        if if_match is not None and if_match != etag:
            self.send_empty(412)
            return
        if range_header is None:
            # Both requests must arrive before either can finish. Send
            # the second body first, regardless of handler arrival order.
            release = None
            if mode in PAIRED_KEYS:
                first, second = PAIRED_KEYS[mode]
                with STATS_LOCK:
                    stats = STATS[case]
                if object_key == first:
                    stats.first_arrived.set()
                    if not stats.second_sent.wait(5):
                        self.send_empty(409)
                        return
                elif object_key == second:
                    if not stats.first_arrived.wait(5):
                        self.send_empty(409)
                        return
                    if mode == "split_time_values_bad":
                        # Return a later transport error before the short timestamp.
                        self.send_empty(403)
                        stats.second_sent.set()
                        return
                    release = stats.second_sent
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", etag)
            self.end_headers()
            self.wfile.write(body)
            if release is not None:
                release.set()
            return
        if mode == "range_200":
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", etag)
            self.end_headers()
            self.wfile.write(body)
            return

        selected = parse_range(range_header, len(body))
        if selected is None:
            self.send_empty(416, Content_Range=f"bytes */{len(body)}")
            return
        start, end = selected
        response_body = body[start : end + 1]
        content_range = f"bytes {start}-{end}/{len(body)}"
        if mode == "bad_content_range":
            content_range = f"bytes 0-{len(response_body) - 1}/{len(body)}"
        self.send_response(206)
        self.send_header("Content-Range", content_range)
        self.send_header("Content-Length", str(len(response_body)))
        if mode != "no_etag":
            self.send_header("ETag", etag)
        self.end_headers()
        self.wfile.write(response_body)


if __name__ == "__main__":
    if not FIXTURE_ROOT.is_dir():
        raise SystemExit(f"fixture root is unavailable: {FIXTURE_ROOT}")
    server = ZarrHttpServer((HOST, PORT), Handler)
    server.serve_forever()
