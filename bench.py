"""Fault-injection and throughput benchmark for eventspool.

Usage: python bench.py [trials]
Prints tables and writes bench_results.json.
"""
import json
import os
import random
import sys
import tempfile
import time

from eventspool import Ingest, Uploader, Writer, segments

EVENTS = 400
SYNC_EVERY = 16
P_UPLOAD = 0.30
P_DROP_REQUEST = 0.10
P_DROP_RESPONSE = 0.10
P_CRASH = 0.02


def make_payload(i):
    return json.dumps({"id": i, "kind": "click", "x": i % 1920, "y": i % 1080,
                       "window": "editor"}).encode()


def tear(path, durable_size, rng):
    """Simulate power loss: keep a random prefix of the bytes that were
    written after the last fsync, then sometimes leave junk behind."""
    size = os.path.getsize(path)
    keep = rng.randint(durable_size, size)
    with open(path, "r+b") as f:
        f.truncate(keep)
        if rng.random() < 0.5:
            f.seek(keep)
            f.write(bytes(rng.randrange(256) for _ in range(rng.randint(1, 64))))


class FlakySink:
    def __init__(self, apply, rng):
        self.apply = apply
        self.rng = rng
        self.faults = True

    def __call__(self, session, batch):
        r = self.rng.random() if self.faults else 1.0
        if r < P_DROP_REQUEST:
            raise TimeoutError("request lost")
        out = self.apply(session, batch)
        if r < P_DROP_REQUEST + P_DROP_RESPONSE:
            raise TimeoutError("response lost")
        return out


class SpoolPipeline:
    """eventspool. hold_back=False ships every record it can read,
    including ones not yet fsynced, to show why the watermark matters."""

    def __init__(self, d, rng, hold_back):
        self.d, self.rng, self.hold_back = d, rng, hold_back
        self.ingest = Ingest()
        self.sink = FlakySink(self.ingest.apply, rng)
        self.confirmed = set()
        self.pending = []
        self._open()

    def _open(self):
        # fsync is modelled, not called: tear() decides what survives a crash
        self.w = Writer(self.d, "s", sync_every=SYNC_EVERY, segment_bytes=8192,
                        fsync=False)
        self.up = Uploader(self.d, "s", self.sink, batch=25, fsync=False)

    def append(self, i):
        self.w.append(make_payload(i))
        self.pending.append(i)
        self.w._f.flush()  # bytes reach the OS; only fsync makes them durable
        if self.w.durable_seq == self.w.next_seq - 1:
            self.confirmed.update(self.pending)
            self.pending = []

    def upload(self):
        upto = self.w.durable_seq if self.hold_back else None
        try:
            return self.up.step(upto)
        except TimeoutError:
            return -1

    def crash(self):
        self.w._f.close()
        tear(self.w._path, self.w.durable_size, self.rng)
        self.pending = []
        self._open()

    def finish(self):
        self.w.sync()
        self.confirmed.update(self.pending)
        self.sink.faults = False
        while self.up.step(self.w.durable_seq) > 0:
            pass
        self.w.close()
        return [json.loads(p)["id"] for p in self.ingest.events.get("s", [])]


class NaivePipeline:
    """Baseline: JSON lines, same group commit, cursor = number of lines
    acknowledged, retry on timeout, server appends whatever it receives."""

    def __init__(self, d, rng):
        self.d, self.rng = d, rng
        self.path = os.path.join(d, "events.jsonl")
        self.cursor_path = os.path.join(d, "cursor")
        self.received = []
        self.sink = FlakySink(self._apply, rng)
        self.confirmed = set()
        self.pending = []
        self._open()

    def _apply(self, session, batch):
        self.received.extend(batch)
        return len(batch)

    def _open(self):
        self.f = open(self.path, "ab")
        self.size = os.path.getsize(self.path)
        self.durable_size = self.size
        self.unsynced = 0
        try:
            self.cursor = int(open(self.cursor_path).read())
        except (OSError, ValueError):
            self.cursor = 0

    def append(self, i):
        line = make_payload(i) + b"\n"
        self.f.write(line)
        self.f.flush()
        self.size += len(line)
        self.pending.append(i)
        self.unsynced += 1
        if self.unsynced >= SYNC_EVERY:
            self._sync()

    def _sync(self):
        self.unsynced = 0  # modelled fsync, same as the spool pipelines
        self.durable_size = self.size
        self.confirmed.update(self.pending)
        self.pending = []

    def upload(self):
        with open(self.path, "rb") as f:
            lines = f.read().split(b"\n")[:-1]
        chunk = lines[self.cursor:self.cursor + 25]
        if not chunk:
            return 0
        batch = []
        for line in chunk:
            try:
                batch.append(json.loads(line)["id"])
            except (ValueError, KeyError, TypeError):
                pass  # unreadable line, skip it
        try:
            self.sink("s", batch)
        except TimeoutError:
            return -1
        self.cursor += len(chunk)
        with open(self.cursor_path, "w") as f:
            f.write(str(self.cursor))
        return len(chunk)

    def crash(self):
        self.f.close()
        tear(self.path, self.durable_size, self.rng)
        self.pending = []
        self._open()

    def finish(self):
        self._sync()
        self.sink.faults = False
        while self.upload() > 0:
            pass
        self.f.close()
        return self.received


def run_trial(kind, seed):
    rng = random.Random(seed)
    with tempfile.TemporaryDirectory() as d:
        if kind == "naive":
            p = NaivePipeline(d, rng)
        else:
            p = SpoolPipeline(d, rng, hold_back=(kind == "spool"))
        crashes = 0
        for i in range(1, EVENTS + 1):
            p.append(i)
            if rng.random() < P_UPLOAD:
                p.upload()
            if rng.random() < P_CRASH:
                p.crash()
                crashes += 1
        delivered = p.finish()
        seen = set(delivered)
        lost = len(p.confirmed - seen)
        dup = len(delivered) - len(seen)
        disorder = int(delivered != sorted(delivered))
        return {"confirmed": len(p.confirmed), "lost": lost, "dup": dup,
                "disorder": disorder, "crashes": crashes,
                "bad": int(bool(lost or dup or disorder))}


def fault_table(trials):
    rows = {}
    for kind in ("naive", "spool_ship_all", "spool"):
        tot = {"confirmed": 0, "lost": 0, "dup": 0, "disorder": 0,
               "crashes": 0, "bad": 0}
        for seed in range(trials):
            r = run_trial(kind, seed)
            for k in tot:
                tot[k] += r[k]
        tot["trials"] = trials
        rows[kind] = tot
    return rows


def throughput():
    out = {}
    payload = make_payload(123456)
    for sync_every, n in ((1, 300), (64, 200000), (1024, 200000)):
        with tempfile.TemporaryDirectory() as d:
            w = Writer(d, "s", sync_every=sync_every)
            t = time.perf_counter()
            for _ in range(n):
                w.append(payload)
            w.close()
            dt = time.perf_counter() - t
            out["append_sync_every_%d" % sync_every] = round(n / dt)
    with tempfile.TemporaryDirectory() as d:
        n = 200000
        w = Writer(d, "s", sync_every=1024)
        for _ in range(n):
            w.append(payload)
        w.sync()
        ing = Ingest()
        up = Uploader(d, "s", ing.apply, batch=2000)
        t = time.perf_counter()
        while up.step(w.durable_seq) > 0:
            pass
        dt = time.perf_counter() - t
        out["upload_and_ingest"] = round(n / dt)
        assert len(ing.events["s"]) == n
        w.close()
        path = segments(d, "s")[-1][1]
        t = time.perf_counter()
        w2 = Writer(d, "s")
        out["recovery_ms"] = round((time.perf_counter() - t) * 1000, 2)
        out["recovery_segment_bytes"] = os.path.getsize(path)
        out["payload_bytes"] = len(payload)
        w2.close()
    return out


def main():
    trials = int(sys.argv[1]) if len(sys.argv) > 1 else 500
    rows = fault_table(trials)
    print("fault injection: %d trials x %d events, sync every %d" %
          (trials, EVENTS, SYNC_EVERY))
    print("%-16s %8s %10s %7s %7s %10s %11s" % (
        "pipeline", "crashes", "confirmed", "lost", "dup", "disorder", "bad trials"))
    for kind, r in rows.items():
        print("%-16s %8d %10d %7d %7d %10d %6d/%d" % (
            kind, r["crashes"], r["confirmed"], r["lost"], r["dup"],
            r["disorder"], r["bad"], r["trials"]))
    tp = throughput()
    print()
    for k, v in tp.items():
        print("%-28s %s" % (k, v))
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                           "bench_results.json"), "w") as f:
        json.dump({"fault_injection": rows, "throughput": tp}, f, indent=1)


if __name__ == "__main__":
    main()
