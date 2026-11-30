# eventspool

A crash-safe local event log with exactly-once upload, for clients that record a lot of small events.

I built this after reading a job posting about data capture workflows on desktop (Python) and pipelines that take heavy load, from a company that records human demonstrations of computer tasks. A recorder like that produces a stream of clicks, key presses and screenshot references on someone else's laptop. The laptop can lose power, the network can drop a response, and the recording is only useful as training data if the server ends up with every event once and in order. `eventspool` is my attempt at that one slice: the part between "the event happened" and "the server has it".

It is one file, about 270 lines of Python, standard library only.

## Results

`python bench.py 1000` runs 1000 simulated recording sessions of 400 events for each of three pipelines. Every session has random upload attempts, 10% lost requests, 10% lost responses, and a 2% chance per event of a crash that keeps a random prefix of the bytes written since the last fsync and sometimes leaves junk after them. A "confirmed" event is one the writer reported as durable. The check is that every confirmed event reaches the server exactly once and in order.

| pipeline | crashes | confirmed events | lost | duplicated | sessions with any error |
|---|---|---|---|---|---|
| JSON lines + line-count cursor + retry | 7884 | 343,563 | 16,514 (4.81%) | 43,274 | 1000 / 1000 |
| eventspool, uploading records before fsync | 7880 | 338,585 | 15,288 (4.52%) | 0 | 984 / 1000 |
| eventspool | 7939 | 338,323 | 0 | 0 | 0 / 1000 |

The baseline is what I would have written without thinking about it: append JSON lines, remember how many lines were acknowledged, retry on timeout, skip lines that do not parse.

Throughput on the machine I had (a shared cloud container, 71 byte payloads, real fsync):

| measurement | result |
|---|---|
| append, fsync every event | 265 events/s |
| append, fsync every 64 events | 51,427 events/s |
| append, fsync every 1024 events | 798,358 events/s |
| upload and ingest, in process, batches of 2000 | 777,411 events/s |
| reopen and verify a 622 KB tail segment | 9.31 ms |

These timings moved a lot between runs. An earlier run on the same container gave 6,838 events/s for the fsync-every-64 row. Treat them as rough sizes. The fault-injection table is seeded and does not depend on timing.

## How it works

**Framing.** Each record is `length, crc32, sequence number, payload`. The checksum covers the sequence number and the payload. On open, the writer scans the last segment and cuts it at the first frame that is short, fails the checksum, or has a sequence number that does not follow the previous one. That removes a half-written record and any junk after it, so the next append cannot be glued onto a torn one.

**Group commit with a watermark.** `Writer(sync_every=N)` calls fsync once per N appends. `writer.durable_seq` is the highest sequence number known to be on disk. A crash can lose events above the watermark, and the caller knows which ones.

**Upload.** `Uploader.step(upto)` reads a batch after its cursor and sends it. The server (`Ingest`) keeps one integer per session, the highest sequence number it has accepted. It drops anything at or below that number, rejects a batch that skips ahead, and returns the number. The uploader takes that answer as its new cursor. The cursor file on disk is only a hint, so losing it costs one resend and no duplicates.

```python
from eventspool import Writer, Uploader, Ingest

w = Writer("spool_dir", "session-42", sync_every=64)
seq = w.append(b'{"kind": "click", "x": 10, "y": 20}')

server = Ingest()                      # stands in for an HTTP endpoint
up = Uploader("spool_dir", "session-42", server.apply)
w.sync()
up.step(upto=w.durable_seq)
up.gc()                                # delete fully acknowledged segments
```

## A mistake the fault injection catches

The obvious uploader sends every record it can read from the file. I kept that variant in `bench.py` as `spool_ship_all`, the middle row of the table. It never duplicates anything, and it loses 4.52% of confirmed events, in 984 of 1000 sessions. The cause: a record can be readable but not yet fsynced. If it is uploaded and then a crash removes it from the file, the writer restarts and gives the same sequence number to a new event. The server has already seen that number, so it drops the new event as a duplicate. The fix is the `upto` argument: the uploader only sends records at or below the durable watermark.

## Limits

- The crashes are simulated. The benchmark truncates the file between the last modelled fsync and the end, and does not call fsync during the fault trials. I have not pulled power on a real machine, and I have not tested filesystems that reorder or partially persist writes in other ways.
- It is not connected to any real capture product or API. The "server" is an in-memory class in the same process. A real one would persist its per-session number in the same transaction as the events.
- The writer and uploader must share a process, because the durable watermark lives in memory. A separate uploader process could only safely send sealed segments.
- One writer per session. Nothing stops two writers from opening the same session.
- Payloads are opaque bytes. Screenshots or video would go to blob storage with a reference in the event, and I did not build that.
- A flipped bit in the middle of an old segment stops reads at that point. There is no repair.

## Run it

```
python test_eventspool.py
python bench.py 1000
```

Tested on Python 3.13. Nothing to install. The 1000-trial benchmark took about 6 minutes here. Pass a smaller number for a quicker run.
