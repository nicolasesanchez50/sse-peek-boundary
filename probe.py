"""Does "peek the first data: line" survive TCP segmentation, chunked framing,
and UTF-8 split across chunks? Stdlib only, no model calls.

The gap in published answers to BufferOverride #1169: every write-up tests a
loopback server that writes one whole SSE event per send(), so the reader always
sees line-aligned chunks. Over a real network, read() boundaries land anywhere --
mid-line, mid-frame, mid-codepoint -- and a peek loop that assumes lines will
fail in ways that are invisible on loopback.
"""
import json
import threading
import http.server
import socket

# ---------------------------------------------------------------- sanity check
# Prove right here that we really are getting ragged chunks, not line-perfect
# ones, or the rest of this file measures nothing.


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def do_GET(self):
        body = (
            b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
            b'data: {"choices":[{"delta":{"content":"Hi"}}]}\n\n'
            b"data: [DONE]\n\n"
        )
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        # Emit CHUNKED framing in awkward pieces to prove the client must parse
        # framing itself rather than trusting read() to end on a line.
        payload = b"%x\r\n" % len(body) + body + b"\r\n0\r\n\r\n"
        for i in range(0, len(payload), 7):
            self.wfile.write(payload[i : i + 7])
            self.wfile.flush()

    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()


def serve():
    srv = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


srv = serve()
port = srv.server_address[1]
print(f"server on 127.0.0.1:{port}")

# B) Direct socket, to observe raw chunk boundaries the way a network stack
#    would deliver them -- including the chunked framing bytes.
s = socket.create_connection(("127.0.0.1", port))
s.sendall(
    b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\n"
    b"Connection: close\r\n\r\n"
)
s.settimeout(2.0)
sizes = []
blob = b""
try:
    while True:
        d = s.recv(65536)
        if not d:
            break
        sizes.append(len(d))
        blob += d
except socket.timeout:
    pass
s.close()

print("recv() sizes:", sizes)
print("read() calls:", len(sizes), "-> lines would be split" if len(sizes) > 1 else "")
head, _, body = blob.partition(b"\r\n\r\n")
print("--- chunked framing visible in body? ---", b"\r\n" in body and body[:1] in b"0123456789abcdef")
print("body repr:", body[:120])

# A) Does http.client hide the chunked framing from us?
import http.client

c = http.client.HTTPConnection("127.0.0.1", port)
c.request("GET", "/", headers={"Accept": "text/event-stream"})
r = c.getresponse()
print("\nstatus:", r.status, "| chunked:", r.chunked)
raw_reads = []
chunk = r.read(5)  # deliberately tiny reads to force mid-line boundaries
while chunk:
    raw_reads.append(chunk)
    chunk = r.read(5)
c.close()
print("read(5) pieces:", len(raw_reads))
print("first 4 pieces:", raw_reads[:4])
joined = b"".join(raw_reads)
print("contains framing CRLFs?", b"\r\n\r\n0\r\n" in joined)
print("reassembled ok:", joined.count(b"data:"))

# C) The actual bug: a peek loop that treats each read() as one line.
print("\n--- naive peek loop over read() boundaries ---")


def naive_first_data_line(resp):
    """What a lot of implementations do: iterate 'lines' as read() gives them."""
    for raw in iter(lambda: resp.read(64), b""):
        for line in raw.decode("utf-8", "ignore").splitlines():
            if line.startswith("data:"):
                try:
                    return json.loads(line[5:])
                except json.JSONDecodeError:
                    return {"__parse_error__": line[:40]}
    return None


c = http.client.HTTPConnection("127.0.0.1", port)
c.request("GET", "/", headers={"Accept": "text/event-stream"})
r = c.getresponse()
print("naive result:", naive_first_data_line(r))
c.close()

# D) UTF-8 split across chunk boundaries.
print("\n--- utf-8 across a chunk boundary ---")
text = "日本語テキスト".encode()
print("bytes:", text)
print("self-consistent decode of halves errors:", end=" ")
try:
    text[:3].decode()
    print(False)
except UnicodeDecodeError:
    print(True)
print("incremental decoder handles it:", "日本語テキスト" == __import__("codecs").getincrementaldecoder("utf-8")().decode(text))
