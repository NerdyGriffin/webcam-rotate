#!/usr/bin/env python3
"""Lossless 180-degree rotation proxy for an MJPEG streamer (ustreamer / mjpg-streamer).

Sits between nginx and the streamer. Stream and snapshot JPEGs are rotated in the DCT
domain with libturbojpeg's tjTransform, so there is no decode/re-encode and no quality
loss. Every other request is passed through to the streamer unchanged.
"""

import argparse
import asyncio
import concurrent.futures
import ctypes
import ctypes.util
import logging
import signal
import time
from urllib.parse import parse_qs, urlsplit

log = logging.getLogger("webcam-rotate")

BOUNDARY = b"boundarydonotcross"
MAX_HEAD = 64 * 1024
MAX_FRAME = 64 * 1024 * 1024
LINGER_S = 5.0  # keep the upstream stream open this long after the last client leaves
FRESH_S = 1.0  # a stream frame younger than this can answer a snapshot request
IO_TIMEOUT_S = 10.0
SNAPSHOT_TRIES = 3  # cameras emit the odd truncated frame; fetch another instead of failing
LOG_EVERY_S = 60.0  # per distinct warning


# --------------------------------------------------------------------------- transform

TJXOP_ROT180 = 6
TJXOPT_PERFECT = 1


class _TJRegion(ctypes.Structure):
    _fields_ = [("x", ctypes.c_int), ("y", ctypes.c_int), ("w", ctypes.c_int), ("h", ctypes.c_int)]


class _TJTransform(ctypes.Structure):
    _fields_ = [
        ("r", _TJRegion),
        ("op", ctypes.c_int),
        ("options", ctypes.c_int),
        ("data", ctypes.c_void_p),
        ("customFilter", ctypes.c_void_p),
    ]


class TransformError(Exception):
    pass


class Rotator:
    """tjTransform wrapper. A handle is not thread-safe: use from one thread at a time."""

    def __init__(self):
        name = ctypes.util.find_library("turbojpeg") or "libturbojpeg.so.0"
        try:
            lib = ctypes.CDLL(name)
        except OSError as e:
            raise SystemExit(f"cannot load libturbojpeg ({e}); install libturbojpeg0") from e
        lib.tjInitTransform.restype = ctypes.c_void_p
        lib.tjTransform.restype = ctypes.c_int
        lib.tjTransform.argtypes = [
            ctypes.c_void_p,
            ctypes.c_char_p,
            ctypes.c_ulong,
            ctypes.c_int,
            ctypes.POINTER(ctypes.POINTER(ctypes.c_ubyte)),
            ctypes.POINTER(ctypes.c_ulong),
            ctypes.POINTER(_TJTransform),
            ctypes.c_int,
        ]
        lib.tjFree.restype = None
        lib.tjFree.argtypes = [ctypes.POINTER(ctypes.c_ubyte)]
        lib.tjGetErrorStr2.restype = ctypes.c_char_p
        lib.tjGetErrorStr2.argtypes = [ctypes.c_void_p]
        self._lib = lib
        self._handle = lib.tjInitTransform()
        if not self._handle:
            raise SystemExit("tjInitTransform failed")
        # PERFECT: fail instead of leaving partial edge blocks unrotated.
        self._xform = _TJTransform(op=TJXOP_ROT180, options=TJXOPT_PERFECT)

    def rotate180(self, jpeg: bytes) -> bytes:
        dst = ctypes.POINTER(ctypes.c_ubyte)()
        size = ctypes.c_ulong(0)
        rc = self._lib.tjTransform(
            self._handle, jpeg, len(jpeg), 1, ctypes.byref(dst), ctypes.byref(size),
            ctypes.byref(self._xform), 0,
        )
        try:
            if rc != 0:
                msg = self._lib.tjGetErrorStr2(self._handle) or b"unknown error"
                raise TransformError(msg.decode(errors="replace"))
            return ctypes.string_at(dst, size.value)
        finally:
            if dst:
                self._lib.tjFree(dst)


# --------------------------------------------------------------------------- HTTP helpers


async def read_head(reader: asyncio.StreamReader):
    """Read a request/status line plus headers. Returns (first_line, {lower-name: value})."""
    try:
        raw = await reader.readuntil(b"\r\n\r\n")
    except asyncio.LimitOverrunError as e:
        raise ValueError("header block too large") from e
    lines = raw[:-4].split(b"\r\n")
    headers = {}
    for line in lines[1:]:
        name, sep, value = line.partition(b":")
        if sep:
            headers[name.strip().lower().decode("latin-1")] = value.strip().decode("latin-1")
    return lines[0].decode("latin-1"), headers


async def read_part(reader: asyncio.StreamReader) -> bytes:
    """Read one part of a multipart/x-mixed-replace stream and return its body."""
    length = None
    seen_boundary = False
    while True:
        line = (await reader.readline())
        if not line:
            raise asyncio.IncompleteReadError(b"", None)
        line = line.strip()
        if not line:
            if seen_boundary and length is not None:
                break
            continue  # blank line between parts
        if line.startswith(b"--"):
            seen_boundary = True
            length = None
            continue
        name, _, value = line.partition(b":")
        if name.strip().lower() == b"content-length":
            length = int(value.strip())
    if not 0 < length <= MAX_FRAME:
        raise ValueError(f"bad part length {length}")
    return await reader.readexactly(length)


def classify(target: str) -> str:
    """Map a request target to 'stream', 'snapshot' or 'pass'."""
    parts = urlsplit(target)
    path = parts.path.rstrip("/") or "/"
    action = parse_qs(parts.query).get("action", [""])[0]
    if path == "/stream" or (path == "/" and action == "stream"):
        return "stream"
    if path == "/snapshot" or (path == "/" and action == "snapshot"):
        return "snapshot"
    return "pass"


# --------------------------------------------------------------------------- proxy


class Proxy:
    def __init__(self, upstream_host: str, upstream_port: int):
        self.up_host = upstream_host
        self.up_port = upstream_port
        self.rotator = Rotator()
        # One worker: the tjTransform handle must not be used concurrently.
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="tj")
        self.clients = 0
        self.pump_task = None
        self.stop_handle = None
        self.raw = None  # latest unrotated frame from upstream
        self.raw_event = asyncio.Event()
        self.frame = None  # latest rotated frame
        self.frame_seq = 0
        self.frame_time = 0.0
        self.frame_cond = asyncio.Condition()
        self._warned = {}  # message -> [last logged, occurrences since]

    def warn_limited(self, msg: str):
        now = time.monotonic()
        last, count = self._warned.get(msg, (None, 0))
        if last is not None and now - last < LOG_EVERY_S:
            self._warned[msg] = (last, count + 1)
            return
        self._warned[msg] = (now, 0)
        log.warning("%s%s", msg, f" (+{count} more since last report)" if count else "")

    async def rotate(self, jpeg: bytes) -> bytes:
        return await asyncio.get_running_loop().run_in_executor(
            self.pool, self.rotator.rotate180, jpeg
        )

    async def open_upstream(self):
        return await asyncio.wait_for(
            asyncio.open_connection(self.up_host, self.up_port, limit=MAX_HEAD), IO_TIMEOUT_S
        )

    # ---- shared upstream stream

    def acquire(self):
        self.clients += 1
        if self.stop_handle:
            self.stop_handle.cancel()
            self.stop_handle = None
        if self.pump_task is None:
            self.pump_task = asyncio.create_task(self._pump())

    def release(self):
        self.clients -= 1
        if self.clients == 0:
            self.stop_handle = asyncio.get_running_loop().call_later(LINGER_S, self._stop_pump)

    def _stop_pump(self):
        self.stop_handle = None
        if self.clients == 0 and self.pump_task:
            self.pump_task.cancel()
            self.pump_task = None
            self.raw = None
            self.frame = None

    async def _pump(self):
        log.info("stream client connected: opening upstream stream")
        rotate_task = asyncio.create_task(self._rotate_loop())
        backoff = 0.5
        try:
            while True:
                writer = None
                try:
                    reader, writer = await self.open_upstream()
                    writer.write(b"GET /stream HTTP/1.0\r\nHost: localhost\r\n\r\n")
                    await writer.drain()
                    status, _ = await asyncio.wait_for(read_head(reader), IO_TIMEOUT_S)
                    if " 200" not in status:
                        raise ConnectionError(f"upstream stream answered: {status}")
                    while True:
                        self.raw = await asyncio.wait_for(read_part(reader), IO_TIMEOUT_S)
                        self.raw_event.set()
                        backoff = 0.5
                except (OSError, ValueError, asyncio.IncompleteReadError, asyncio.TimeoutError) as e:
                    log.warning("upstream stream lost (%s: %s); retrying in %.1fs",
                                type(e).__name__, e, backoff)
                finally:
                    if writer:
                        writer.close()
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 5.0)
        finally:
            rotate_task.cancel()
            log.info("no stream clients: upstream stream closed")

    async def _rotate_loop(self):
        # Separate from the reader so a slow transform drops frames instead of adding latency.
        while True:
            await self.raw_event.wait()
            self.raw_event.clear()
            raw = self.raw
            if raw is None:
                continue
            try:
                rotated = await self.rotate(raw)
            except TransformError as e:
                self.warn_limited(f"stream frame skipped, cannot rotate losslessly: {e}")
                continue
            async with self.frame_cond:
                self.frame = rotated
                self.frame_seq += 1
                self.frame_time = time.monotonic()
                self.frame_cond.notify_all()

    # ---- request handlers

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            request, headers = await asyncio.wait_for(read_head(reader), IO_TIMEOUT_S)
            method, target, *_ = request.split(" ")
            kind = classify(target) if method in ("GET", "HEAD") else "pass"
            if kind == "stream" and method == "GET":
                await self.serve_stream(writer)
            elif kind == "snapshot" and method == "GET":
                await self.serve_snapshot(writer)
            else:
                await self.serve_passthrough(method, target, headers, reader, writer)
        except (OSError, ValueError, asyncio.IncompleteReadError, asyncio.TimeoutError):
            pass  # client went away or sent garbage
        finally:
            writer.close()

    async def serve_stream(self, writer: asyncio.StreamWriter):
        writer.write(
            b"HTTP/1.0 200 OK\r\n"
            b"Access-Control-Allow-Origin: *\r\n"
            b"Cache-Control: no-store, no-cache, must-revalidate, max-age=0\r\n"
            b"Pragma: no-cache\r\n"
            b"Connection: close\r\n"
            b"Content-Type: multipart/x-mixed-replace;boundary=" + BOUNDARY + b"\r\n\r\n"
        )
        self.acquire()
        try:
            seq = 0
            while True:
                async with self.frame_cond:
                    try:
                        await asyncio.wait_for(
                            self.frame_cond.wait_for(
                                lambda: self.frame is not None and self.frame_seq != seq
                            ),
                            IO_TIMEOUT_S,
                        )
                    except asyncio.TimeoutError:
                        if writer.is_closing():
                            return
                        continue
                    seq, frame = self.frame_seq, self.frame
                writer.write(
                    b"--" + BOUNDARY + b"\r\nContent-Type: image/jpeg\r\nContent-Length: "
                    + str(len(frame)).encode() + b"\r\nX-Timestamp: "
                    + f"{time.time():.6f}".encode() + b"\r\n\r\n"
                )
                writer.write(frame)
                writer.write(b"\r\n")
                # Backpressure: a slow client skips to the newest frame on its next turn.
                await writer.drain()
        finally:
            self.release()

    async def fetch_snapshot(self) -> bytes:
        reader, writer = await self.open_upstream()
        try:
            writer.write(b"GET /snapshot HTTP/1.0\r\nHost: localhost\r\n\r\n")
            await writer.drain()
            status, headers = await asyncio.wait_for(read_head(reader), IO_TIMEOUT_S)
            if " 200" not in status:
                raise ConnectionError(f"upstream snapshot answered: {status}")
            if "content-length" in headers:
                length = int(headers["content-length"])
                if not 0 < length <= MAX_FRAME:
                    raise ValueError(f"bad snapshot length {length}")
                return await asyncio.wait_for(reader.readexactly(length), IO_TIMEOUT_S)
            return await asyncio.wait_for(reader.read(MAX_FRAME), IO_TIMEOUT_S)
        finally:
            writer.close()

    async def serve_snapshot(self, writer: asyncio.StreamWriter):
        frame = None
        if self.frame is not None and time.monotonic() - self.frame_time < FRESH_S:
            frame = self.frame
        else:
            for _ in range(SNAPSHOT_TRIES):
                try:
                    frame = await self.rotate(await self.fetch_snapshot())
                    break
                except TransformError as e:
                    self.warn_limited(f"snapshot frame skipped, cannot rotate losslessly: {e}")
                except (OSError, ValueError, asyncio.IncompleteReadError, asyncio.TimeoutError) as e:
                    self.warn_limited(f"snapshot failed ({type(e).__name__}: {e})")
                    break
        if frame is None:
            body = b"snapshot unavailable\n"
            writer.write(
                b"HTTP/1.0 502 Bad Gateway\r\nContent-Type: text/plain\r\nConnection: close\r\n"
                b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body
            )
        else:
            writer.write(
                b"HTTP/1.0 200 OK\r\n"
                b"Access-Control-Allow-Origin: *\r\n"
                b"Cache-Control: no-store, no-cache, must-revalidate, max-age=0\r\n"
                b"Pragma: no-cache\r\n"
                b"Connection: close\r\n"
                b"Content-Type: image/jpeg\r\n"
                b"Content-Length: " + str(len(frame)).encode() + b"\r\n\r\n"
            )
            writer.write(frame)
        await writer.drain()

    async def serve_passthrough(self, method, target, headers, reader, writer):
        try:
            up_reader, up_writer = await self.open_upstream()
        except (OSError, asyncio.TimeoutError):
            writer.write(b"HTTP/1.0 502 Bad Gateway\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
            return
        try:
            head = [f"{method} {target} HTTP/1.0"]
            head += [f"{k}: {v}" for k, v in headers.items() if k not in ("connection", "keep-alive")]
            head.append("Connection: close")
            up_writer.write(("\r\n".join(head) + "\r\n\r\n").encode("latin-1"))
            body_len = int(headers.get("content-length", 0) or 0)
            if 0 < body_len <= MAX_HEAD:
                up_writer.write(await asyncio.wait_for(reader.readexactly(body_len), IO_TIMEOUT_S))
            await up_writer.drain()
            while True:
                chunk = await asyncio.wait_for(up_reader.read(65536), 60)
                if not chunk:
                    break
                writer.write(chunk)
                await writer.drain()
        finally:
            up_writer.close()


def host_port(value: str):
    host, _, port = value.rpartition(":")
    return host or "127.0.0.1", int(port)


async def amain(args):
    proxy = Proxy(*args.upstream)
    server = await asyncio.start_server(proxy.handle, *args.listen, limit=MAX_HEAD)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    log.info("listening on %s:%d, upstream %s:%d", *args.listen, *args.upstream)
    async with server:
        await stop.wait()
    log.info("stopped")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--listen", type=host_port, default=("127.0.0.1", 8080), metavar="HOST:PORT")
    parser.add_argument("--upstream", type=host_port, default=("127.0.0.1", 8084), metavar="HOST:PORT")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    asyncio.run(amain(args))


if __name__ == "__main__":
    main()
