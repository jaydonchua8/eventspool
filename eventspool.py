"""eventspool: a crash-safe local event log with exactly-once upload.

A capture client appends events to segment files on disk. An uploader ships
them to a server in batches. The server keeps one integer per session.
Standard library only.
"""
import os
import struct
import zlib

HEADER = struct.Struct("<IIQ")  # payload length, crc32(seq + payload), seq
MAX_PAYLOAD = 16 * 1024 * 1024
_SEQ = struct.Struct("<Q")


def _crc(seq, payload):
    return zlib.crc32(payload, zlib.crc32(_SEQ.pack(seq))) & 0xFFFFFFFF


def _seg_name(session, first_seq):
    return "%s-%012d.seg" % (session, first_seq)


def segments(dirpath, session):
    """Sorted list of (first_seq, path) for one session."""
    out = []
    prefix = session + "-"
    for name in os.listdir(dirpath):
        if name.startswith(prefix) and name.endswith(".seg"):
            num = name[len(prefix):-4]
            if num.isdigit():
                out.append((int(num), os.path.join(dirpath, name)))
    out.sort()
    return out


def scan(path, expect_seq=None, start=0, limit=None, upto=None):
    """Read valid frames from one segment, starting at byte offset `start`.

    Returns (records, end_offset). Stops at the first frame that is short,
    has a bad checksum, or has a sequence number that does not follow the
    previous one. Everything after that point is treated as a torn write.
    """
    records = []
    with open(path, "rb") as f:
        f.seek(start)
        data = f.read()
    pos = 0
    n = len(data)
    while pos + HEADER.size <= n:
        if limit is not None and len(records) >= limit:
            break
        length, crc, seq = HEADER.unpack_from(data, pos)
        end = pos + HEADER.size + length
        if length > MAX_PAYLOAD or end > n:
            break
        if upto is not None and seq > upto:
            break
        payload = data[pos + HEADER.size:end]
        if _crc(seq, payload) != crc:
            break
        if expect_seq is not None and seq != expect_seq:
            break
        records.append((seq, payload))
        expect_seq = seq + 1
        pos = end
    return records, start + pos


class Writer:
    """Appends events and assigns sequence numbers starting at 1.

    An event is durable once durable_seq >= its seq. With sync_every=N the
    writer calls fsync once per N appends (group commit), so a crash can lose
    at most the last N-1 events, and the caller can tell which ones.
    """

    def __init__(self, dirpath, session, segment_bytes=1 << 20, sync_every=64,
                 fsync=True):
        self.dir = dirpath
        self.session = session
        self.segment_bytes = segment_bytes
        self.sync_every = sync_every
        self.fsync = fsync
        self.truncated_bytes = 0
        self._f = None
        self._pending = 0
        self._recover()

    def _recover(self):
        segs = segments(self.dir, self.session)
        if not segs:
            self.next_seq = 1
            self._open_segment(1)
        else:
            first_seq, path = segs[-1]
            records, valid = scan(path, expect_seq=first_seq)
            size = os.path.getsize(path)
            if valid < size:
                self.truncated_bytes = size - valid
                with open(path, "r+b") as f:
                    f.truncate(valid)
                    f.flush()
                    if self.fsync:
                        os.fsync(f.fileno())
            self.next_seq = first_seq + len(records)
            self._path = path
            self._f = open(path, "ab")
            self._size = valid
        self.durable_seq = self.next_seq - 1
        self.durable_size = self._size

    def _open_segment(self, first_seq):
        self._path = os.path.join(self.dir, _seg_name(self.session, first_seq))
        self._f = open(self._path, "ab")
        self._size = 0

    def append(self, payload):
        if len(payload) > MAX_PAYLOAD:
            raise ValueError("payload too large")
        if self._size >= self.segment_bytes:
            self.sync()
            self._f.close()
            self._open_segment(self.next_seq)
            self.durable_size = 0
        seq = self.next_seq
        self._f.write(HEADER.pack(len(payload), _crc(seq, payload), seq))
        self._f.write(payload)
        self._size += HEADER.size + len(payload)
        self.next_seq = seq + 1
        self._pending += 1
        if self._pending >= self.sync_every:
            self.sync()
        return seq

    def sync(self):
        self._f.flush()
        if self.fsync:
            os.fsync(self._f.fileno())
        self._pending = 0
        self.durable_seq = self.next_seq - 1
        self.durable_size = self._size

    def close(self):
        self.sync()
        self._f.close()


def read_after(dirpath, session, after_seq, limit=500, upto=None, hint=None):
    """Up to `limit` records with after_seq < seq <= upto, in order.

    `hint` is (path, byte_offset) of the record after_seq + 1 if the caller
    knows it. Returns just the records, or (records, next_hint) when a hint
    argument is passed (use hint=() for "no hint yet").
    """
    out = []
    next_hint = ()
    segs = segments(dirpath, session)
    if hint:
        path, offset = hint
        if os.path.exists(path):
            out, end = scan(path, after_seq + 1, offset, limit, upto)
            next_hint = (path, end)
        segs = [s for s in segs if s[0] == after_seq + len(out) + 1]
    else:
        start = 0
        for i, (first_seq, _) in enumerate(segs):
            if first_seq <= after_seq + 1:
                start = i
        segs = segs[start:]
    for first_seq, path in segs:
        if len(out) >= limit:
            break
        if first_seq > after_seq + len(out) + 1:
            break
        offset = 0
        if first_seq <= after_seq:
            skipped, offset = scan(path, first_seq, 0, after_seq - first_seq + 1)
            if len(skipped) < after_seq - first_seq + 1:
                break
        got, end = scan(path, after_seq + len(out) + 1, offset,
                        limit - len(out), upto)
        out.extend(got)
        next_hint = (path, end)
        if upto is not None and out and out[-1][0] >= upto:
            break
    return out if hint is None else (out, next_hint)


class Uploader:
    """Ships records to sink(session, batch) -> server high-water mark.

    The cursor file is only a hint. The server's answer is the truth, so a
    lost or stale cursor costs a resend and never a duplicate.
    """

    def __init__(self, dirpath, session, sink, batch=200, fsync=True):
        self.fsync = fsync
        self.dir = dirpath
        self.session = session
        self.sink = sink
        self.batch = batch
        self._cursor_path = os.path.join(dirpath, session + ".cursor")
        self.cursor = self._load()
        self._hint = ()

    def _load(self):
        try:
            with open(self._cursor_path) as f:
                return int(f.read().strip() or 0)
        except (OSError, ValueError):
            return 0

    def _save(self):
        tmp = self._cursor_path + ".tmp"
        with open(tmp, "w") as f:
            f.write(str(self.cursor))
            f.flush()
            if self.fsync:
                os.fsync(f.fileno())
        os.replace(tmp, self._cursor_path)

    def step(self, upto):
        """Send one batch of records with seq <= upto. Returns count sent.

        Pass the writer's durable_seq as `upto`. Shipping a record that is
        not yet durable is unsafe: see README, "A mistake the fault injection catches".
        """
        records, hint = read_after(self.dir, self.session, self.cursor,
                                   self.batch, upto, self._hint)
        if not records:
            return 0
        self._hint = ()
        hwm = self.sink(self.session, records)
        if hwm == records[-1][0]:
            self._hint = hint  # resume from this byte offset next time
        if hwm != self.cursor:
            self.cursor = hwm
            self._save()
        return len(records)

    def gc(self):
        """Delete segments whose records are all acknowledged."""
        segs = segments(self.dir, self.session)
        removed = 0
        for (first_seq, path), (next_first, _) in zip(segs, segs[1:]):
            if next_first - 1 <= self.cursor:
                os.remove(path)
                removed += 1
        return removed


class Ingest:
    """Server side. Keeps one integer per session instead of a set of ids."""

    def __init__(self):
        self.hwm = {}
        self.events = {}
        self.duplicates_dropped = 0
        self.gaps_rejected = 0

    def apply(self, session, batch):
        h = self.hwm.get(session, 0)
        store = self.events.setdefault(session, [])
        for seq, payload in batch:
            if seq <= h:
                self.duplicates_dropped += 1
                continue
            if seq != h + 1:
                self.gaps_rejected += 1
                break
            store.append(payload)
            h = seq
        self.hwm[session] = h
        return h
