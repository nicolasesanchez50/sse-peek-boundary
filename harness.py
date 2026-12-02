"""Peek-then-commit SSE failover: the case the write-ups miss.

Published answers to BufferOverride #1169 test a loopback server that writes one
whole SSE event per send(), so every read() is line-aligned and JSON.parse on
"the first data line" always works. Over a real network the read boundary lands
anywhere. If the first data: payload is longer than the read buffer it arrives in
pieces, JSON.parse throws, and a peek loop that treats "unparseable" as "not an
error" commits to the model it was trying to reject -- reproducing the original
50-second bug with the mitigation in place.

Stdlib only. No model calls. Every number printed is produced by this run.
"""
import codecs
import http.server
import json
import socket
import threading
import time

# --------------------------------------------------------------------------- #
# A server that emits SSE the way a real upstream does: a role-only delta, or a
# long error payload, possibly split across writes, with a queueing delay.
# --------------------------------------------------------------------------- #

LONG_ERROR = {
    "error": {
        "message": (
            "Network is busy. Run a node or wait. Upstream capacity exhausted for "
            "this model; the request was accepted but could not be scheduled."
        ),
        "code": 502,
        "type": "capacity_error",
        "model": "some-vendor/large-model-2026-11",
    }
}

SHAPES = {
    # (first payload(s), then what happens)
    "error_first": [b'data: %s\n\n' % json.dumps(LONG_ERROR).encode()],
    "role_then_error": [
        b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n',
        b'data: %s\n\n' % json.dumps(LONG_ERROR).encode(),
    ],
    "healthy": [
        b'data: {"choices":[{"delta":{"content":"Hello"}}]}\n\n',
        b'data: {"choices":[{"delta":{"content":" world"}}]}\n\n',
    ],
}


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    shape = "error_first"  # set per-server
    split = 40  # bytes per write; small on purpose to force ragged reads
    queue_delay = 0.0

    def log_message(self, fmt, *args):  # noqa: A002 - matches base signature
        pass

    def do_GET(self):
        events = SHAPES[self.shape]
        body = b"".join(events) + b"data: [DONE]\n\n"
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        try:
            if self.queue_delay:
                # keepalives while "queued", exactly like the asker's upstream
                for _ in range(2):
                    self.wfile.write(b"3\r\n: s\r\n\r\n" if False else b": status\r\n")
                    self.wfile.flush()
                    time.sleep(self.queue_delay)
            framed = b"%x\r\n" % len(body) + body + b"\r\n0\r\n\r\n"
            for i in range(0, len(framed), self.split):
                self.wfile.write(framed[i : i + self.split])
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass


def start(shape, split=40, queue_delay=0.0):
    h = type("H", (Handler,), {"shape": shape, "split": split, "queue_delay": queue_delay})
    srv = http.server.HTTPServer(("127.0.0.1", 0), h)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


# --------------------------------------------------------------------------- #
# Client strategies. All return (committed: bool, note: str, delivered: bytes)
# --------------------------------------------------------------------------- #


def naive_peek(sock, bufsize=64):
    """Treat each read() as a set of complete lines. The common implementation.

    'continue' on non-data lines; JSON.parse the first data line. Any parse
    failure is treated as 'not an error' -> commit.
    """
    f = sock.makefile("rb")
    for raw in iter(lambda: f.read(bufsize), b""):
        for line in raw.decode("utf-8", "ignore").splitlines():
            if not line.startswith("data:"):
                continue
            try:
                j = json.loads(line[5:])
            except json.JSONDecodeError:
                # <-- the bug: unparseable is silently treated as content
                return True, f"committed on unparseable fragment {line[:28]!r}", b""
            if "error" in j and "choices" not in j:
                return False, "saw error, failed over", b""
            ch = (j.get("choices") or [{}])[0].get("delta") or {}
            return True, "committed on first data line", ch.get("content", "").encode()
    return True, "stream ended empty", b""


def line_buffered_peek(sock, bufsize=64):
    """Carry a partial line across reads; commit only on a *content* delta.

    This is the fix: buffer to '\n\n', and require delta.content before commit.
    """
    f = sock.makefile("rb")
    buf = ""
    dec = codecs.getincrementaldecoder("utf-8")(errors="replace")
    for raw in iter(lambda: f.read(bufsize), b""):
        buf += dec.decode(raw)
        while "\n" in buf:
            line, buf = buf.split("\n", 1)
            line = line.rstrip("\r")
            if not line.startswith("data:"):
                continue  # keepalive comment or blank separator
            payload = line[5:].strip()
            if payload == "[DONE]":
                return True, "stream done before content", b""
            try:
                j = json.loads(payload)
            except json.JSONDecodeError:
                continue  # a fragment alone is not a decision
            if "error" in j and "choices" not in j:
                return False, "saw error, failed over", b""
            ch = (j.get("choices") or [{}])[0].get("delta") or {}
            if ch.get("content"):
                return True, "committed on content delta", ch["content"].encode()
    return True, "stream ended", b""


STRATEGIES = {"naive_peek": naive_peek, "line_buffered": line_buffered_peek}


def run_one(shape, strategy, split=40):
    srv = start(shape, split=split)
    port = srv.server_address[1]
    s = socket.create_connection(("127.0.0.1", port))
    s.sendall(
        b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\n"
        b"Connection: close\r\n\r\n"
    )
    # skip headers
    buf = b""
    while b"\r\n\r\n" not in buf:
        d = s.recv(1)
        if not d:
            break
        buf += d
    t0 = time.perf_counter()
    committed, note, delivered = STRATEGIES[strategy](s)
    dt = (time.perf_counter() - t0) * 1000
    s.close()
    srv.shutdown()
    return committed, note, delivered, dt


rows = []
for shape in ("error_first", "role_then_error", "healthy"):
    for strat in STRATEGIES:
        committed, note, delivered, ms = run_one(shape, strat)
        rows.append((shape, strat, committed, note, delivered, ms))

print(f"{'shape':<18}{'strategy':<15}{'commit':<8}{'ms':>7}  note")
print("-" * 96)
for shape, strat, committed, note, delivered, ms in rows:
    print(f"{shape:<18}{strat:<15}{str(committed):<8}{ms:7.2f}  {note}")

print()
print("=== the failure this isolates ===")
for shape, strat, committed, note, delivered, ms in rows:
    if shape in ("error_first", "role_then_error") and committed:
        print(f"BUG: {strat} committed on {shape} -> {note}")

print()
print("=== payload size at which naive_peek starts failing ===")
for split in (4096, 256, 128, 64, 32):
    srv = start("error_first", split=split)
    port = srv.server_address[1]
    s = socket.create_connection(("127.0.0.1", port))
    s.sendall(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
    buf = b""
    while b"\r\n\r\n" not in buf:
        buf += s.recv(1)
    committed, note, _ = naive_peek(s, bufsize=64)
    s.close()
    srv.shutdown()
    print(f"  server write size {split:>5}B -> naive committed={committed}  ({note})")
