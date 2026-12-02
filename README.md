# sse-peek-boundary

Reproduction harness for a gap in peek-then-commit SSE failover:

**"Peek the first `data:` line" is not implementable by treating each `read()` as
a set of complete lines.** Over a real network the read boundary lands anywhere.
When the first `data:` payload is longer than the read buffer, it arrives in
pieces, `JSON.parse` throws, and a peek loop that treats an unparseable fragment
as "not an error" commits to the model it was trying to reject — reproducing the
original 50-second failure with the mitigation in place.

Stdlib only. No model calls. Binds 127.0.0.1 only.

## Run

```
python3 harness.py            # comparative table + failure reproduction
python3 -m unittest -v test_peek.py   # 5 assertions
```

Observed on CPython 3.14.9, Linux 6.8, loopback:

| shape | strategy | commits | note |
|---|---|---|---|
| error_first | naive_peek | **yes (bug)** | committed on unparseable fragment |
| error_first | line_buffered | no | saw error, failed over |
| role_then_error | naive_peek | **yes (bug)** | committed on role-only delta |
| role_then_error | line_buffered | no | saw error, failed over |
| healthy | both | yes | first token delivered |

The naive loop commits on `error_first` at every server write size tested
(4096B down to 32B), because a 64-byte `read()` still cuts the JSON.

## The rule

1. Carry the partial line across reads; decide only on a complete `data:` payload.
2. An unparseable fragment is **no decision** — keep peeking.
3. Commit on `choices[0].delta.content` (or a tool call), never on the 200,
   never on the first `data:` line, never on a role-only delta.
4. After commitment, never transparently retry: a replay delivers a duplicated
   prefix (`"The answer soHello"`), which is worse than an error.
5. Decode incrementally; a multi-byte codepoint can straddle a chunk boundary.

## What this does not test

Real provider behaviour (TTFT distributions, mid-stream resets), billing of
failed attempts, or tool-call deltas as a commitment signal. Only the read-loop
boundary semantics are measured here.
