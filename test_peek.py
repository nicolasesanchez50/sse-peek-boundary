"""Assertions for the peek-then-commit SSE failover rule.

Run: python3 -m unittest -v test_peek.py
Stdlib only, no model calls, no network beyond 127.0.0.1.
"""
import json
import unittest

import harness


class TestPeekGate(unittest.TestCase):
    def test_naive_peek_miscommits_on_segmented_error(self):
        """The bug: read-boundary fragment treated as content -> commits."""
        committed, note, _, _ = harness.run_one("error_first", "naive_peek")
        self.assertTrue(committed, "expected the naive loop to commit on an error")
        self.assertIn("unparseable", note)

    def test_line_buffered_peek_fails_over_on_segmented_error(self):
        committed, note, _, _ = harness.run_one("error_first", "line_buffered")
        self.assertFalse(committed, "line-buffered loop must not commit on error")
        self.assertIn("error", note)

    def test_role_only_delta_is_not_commitment(self):
        """A role-only delta is not content; committing there loses the failover."""
        naive, _, _, _ = harness.run_one("role_then_error", "naive_peek")
        fixed, note, _, _ = harness.run_one("role_then_error", "line_buffered")
        self.assertTrue(naive, "naive commits on role-only delta (known bug)")
        self.assertFalse(fixed, "content-gated peek must wait past role-only delta")

    def test_healthy_stream_still_commits(self):
        for strat in ("naive_peek", "line_buffered"):
            committed, note, delivered, _ = harness.run_one("healthy", strat)
            self.assertTrue(committed, f"{strat} should commit on a healthy stream")
            self.assertIn(b"Hello", delivered or b"", "first token must be delivered")

    def test_no_splice_after_commitment(self):
        """Once content is delivered, a later error must not trigger a silent retry."""
        committed, note, delivered, _ = harness.run_one("healthy", "line_buffered")
        self.assertTrue(committed)
        self.assertEqual(delivered, b"Hello", "exactly the first token, no replayed prefix")


if __name__ == "__main__":
    unittest.main()
