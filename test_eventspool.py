import os
import tempfile
import unittest

from eventspool import (HEADER, Ingest, Uploader, Writer, read_after, scan,
                        segments)


def payloads(n, start=1):
    return [b"event-%06d" % i for i in range(start, start + n)]


class SpoolTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.d = self._tmp.name

    def tearDown(self):
        self._tmp.cleanup()

    def test_roundtrip_and_sequence(self):
        w = Writer(self.d, "s")
        seqs = [w.append(p) for p in payloads(10)]
        w.close()
        self.assertEqual(seqs, list(range(1, 11)))
        got = read_after(self.d, "s", 0, limit=100)
        self.assertEqual([p for _, p in got], payloads(10))

    def test_group_commit_watermark(self):
        w = Writer(self.d, "s", sync_every=4)
        for p in payloads(6):
            w.append(p)
        self.assertEqual(w.durable_seq, 4)
        w.sync()
        self.assertEqual(w.durable_seq, 6)
        w.close()

    def test_rotation_and_read_across_segments(self):
        w = Writer(self.d, "s", segment_bytes=200)
        for p in payloads(50):
            w.append(p)
        w.close()
        self.assertGreater(len(segments(self.d, "s")), 3)
        got = read_after(self.d, "s", 17, limit=1000)
        self.assertEqual([s for s, _ in got], list(range(18, 51)))

    def test_torn_tail_is_truncated(self):
        w = Writer(self.d, "s")
        for p in payloads(5):
            w.append(p)
        w.close()
        path = segments(self.d, "s")[-1][1]
        size = os.path.getsize(path)
        with open(path, "r+b") as f:
            f.truncate(size - 3)
        w = Writer(self.d, "s")
        self.assertEqual(w.next_seq, 5)
        self.assertGreater(w.truncated_bytes, 0)
        self.assertEqual(w.append(b"new"), 5)
        w.close()
        got = read_after(self.d, "s", 0)
        self.assertEqual([p for _, p in got], payloads(4) + [b"new"])

    def test_garbage_tail_is_truncated(self):
        w = Writer(self.d, "s")
        for p in payloads(3):
            w.append(p)
        w.close()
        path = segments(self.d, "s")[-1][1]
        with open(path, "ab") as f:
            f.write(b"\x07" * 40)
        w = Writer(self.d, "s")
        self.assertEqual(w.next_seq, 4)
        self.assertEqual(w.truncated_bytes, 40)
        w.close()

    def test_bit_flip_stops_scan(self):
        w = Writer(self.d, "s")
        for p in payloads(4):
            w.append(p)
        w.close()
        path = segments(self.d, "s")[-1][1]
        frame = HEADER.size + len(payloads(1)[0])
        with open(path, "r+b") as f:
            f.seek(frame * 2 + HEADER.size + 2)
            f.write(b"X")
        records, _ = scan(path, expect_seq=1)
        self.assertEqual(len(records), 2)

    def test_resend_is_deduplicated(self):
        w = Writer(self.d, "s", sync_every=1)
        for p in payloads(30):
            w.append(p)
        ing = Ingest()
        up = Uploader(self.d, "s", ing.apply, batch=10)
        up.step(w.durable_seq)
        os.remove(os.path.join(self.d, "s.cursor"))  # cursor lost
        up = Uploader(self.d, "s", ing.apply, batch=10)
        self.assertEqual(up.cursor, 0)
        while up.step(w.durable_seq):
            pass
        self.assertEqual(ing.events["s"], payloads(30))
        self.assertEqual(ing.duplicates_dropped, 10)
        w.close()

    def test_lost_response_then_retry(self):
        w = Writer(self.d, "s", sync_every=1)
        for p in payloads(5):
            w.append(p)
        ing = Ingest()
        calls = {"n": 0}

        def flaky(session, batch):
            hwm = ing.apply(session, batch)
            calls["n"] += 1
            if calls["n"] == 1:
                raise TimeoutError("response lost")
            return hwm

        up = Uploader(self.d, "s", flaky, batch=5)
        with self.assertRaises(TimeoutError):
            up.step(w.durable_seq)
        up.step(w.durable_seq)
        self.assertEqual(ing.events["s"], payloads(5))
        self.assertEqual(up.cursor, 5)
        w.close()

    def test_gap_is_rejected(self):
        ing = Ingest()
        self.assertEqual(ing.apply("s", [(1, b"a"), (3, b"c")]), 1)
        self.assertEqual(ing.gaps_rejected, 1)
        self.assertEqual(ing.apply("s", [(2, b"b"), (3, b"c")]), 3)
        self.assertEqual(ing.events["s"], [b"a", b"b", b"c"])

    def test_upto_holds_back_undurable_records(self):
        w = Writer(self.d, "s", sync_every=100)
        for p in payloads(7):
            w.append(p)
        w._f.flush()
        ing = Ingest()
        up = Uploader(self.d, "s", ing.apply)
        self.assertEqual(up.step(w.durable_seq), 0)
        w.sync()
        self.assertEqual(up.step(w.durable_seq), 7)
        w.close()

    def test_offset_hint_matches_full_scan(self):
        w = Writer(self.d, "s", segment_bytes=300, sync_every=1)
        for p in payloads(120):
            w.append(p)
        after, hint, got = 0, (), []
        while True:
            recs, hint = read_after(self.d, "s", after, 7, 113, hint)
            if not recs:
                break
            self.assertEqual(recs, read_after(self.d, "s", after, 7, 113))
            got.extend(recs)
            after = recs[-1][0]
        self.assertEqual([s for s, _ in got], list(range(1, 114)))
        w.close()

    def test_stale_hint_after_truncation_returns_nothing_wrong(self):
        w = Writer(self.d, "s", sync_every=1)
        for p in payloads(10):
            w.append(p)
        recs, hint = read_after(self.d, "s", 0, 10, None, ())
        w._f.close()
        path = segments(self.d, "s")[-1][1]
        with open(path, "r+b") as f:
            f.truncate(os.path.getsize(path) - 30)
        w = Writer(self.d, "s", sync_every=1)
        w.append(b"replacement")
        recs, _ = read_after(self.d, "s", 10, 10, None, hint)
        self.assertEqual(recs, [])
        w.close()

    def test_gc_removes_acked_segments(self):
        w = Writer(self.d, "s", segment_bytes=200, sync_every=1)
        for p in payloads(50):
            w.append(p)
        ing = Ingest()
        up = Uploader(self.d, "s", ing.apply)
        while up.step(w.durable_seq):
            pass
        before = len(segments(self.d, "s"))
        removed = up.gc()
        self.assertEqual(removed, before - 1)
        self.assertEqual(w.append(b"more"), 51)
        w.close()

    def test_sessions_are_independent(self):
        a = Writer(self.d, "a", sync_every=1)
        b = Writer(self.d, "b", sync_every=1)
        a.append(b"a1"); b.append(b"b1"); a.append(b"a2")
        ing = Ingest()
        Uploader(self.d, "a", ing.apply).step(a.durable_seq)
        Uploader(self.d, "b", ing.apply).step(b.durable_seq)
        self.assertEqual(ing.events, {"a": [b"a1", b"a2"], "b": [b"b1"]})
        a.close(); b.close()


if __name__ == "__main__":
    unittest.main()
