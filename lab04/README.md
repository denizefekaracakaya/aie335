# Lab 04 - ingestion: batch from an API, and a stream

- **Batch** (Part B): `openlibrary_extract.py` pulls the works of an Open Library subject and every
  author's details and works, page by page, at one request per second. It lands them untouched in
  `raw/openlibrary/<date>/`, with a line in `raw/_manifest.csv`.
  Run: `python openlibrary_extract.py [--subject programming] [--max_authors 25]` (`0` = all authors).
- **Streaming** (Part C): `producer.py` plays the shop. `consumer.py` reads the source Kinesis stream,
  adds four fields (`etl.py`), and routes each session to the USA or the international stream.
  A Firehose delivery stream then takes each of those to its own S3 bucket. Everything runs on moto.
- **Part E**: `consumer_checkpoint.py` is the same ETL with a checkpoint and a dead-letter bucket.

## Part E - done at home

**E1 - the whole subject.** `programming` (published 2022-2026) has 55 works by 85 different authors.
Fetching all 85 authors took **182 requests in 397 s** (about 6.5 minutes). The in-class run of 25
authors took 61 requests in 247 s. Some authors need several pages of works at 50 per page: Paul
J. Deitel has 190 works, Harvey M. Deitel 179. The fetch also pauses before every request and backs
off on retries, so a run sends a little more than one request per second of wall time at most.

The pause is a feature: Open Library is a free service that asks for at most one request per second.
It does not answer `429` but slows down or blocks clients that go faster, and one blocked address
blocks the whole classroom. A batch job has no user waiting, so it has time to be polite. The
trade-off is predictable: the run time grows with the number of requests, and that is fine for
bounded data pulled once a day.

**E2 - a checkpoint.** `consumer_checkpoint.py` saves `{shard: last SequenceNumber}` to
`checkpoint.json` (atomically, after every poll of a shard). On start it uses
`AFTER_SEQUENCE_NUMBER` for every shard that has a checkpoint, and `TRIM_HORIZON` for the others.
On the 61 records of the source stream:

| Run | Started from | read | sent | dead letter |
|---|---|---|---|---|
| 1 (no checkpoint) | TRIM_HORIZON | 61 | 60 | 1 |
| 2 | after 30 / after 31 | 0 | 0 | 0 |
| 3 (after 2 new sessions) | after 30 / after 31 | 2 | 2 | 0 |

Each session is sent once. `checkpoint.json` is in `.gitignore`, like `raw/`.
A separate script keeps `consumer.py` as the lab built it, so D1 still shows the problem.
Remaining limit: the checkpoint is written after a poll, not after each record. A crash in the
middle of a poll can still repeat a few records (at least once), so the destination should
tolerate duplicates, for example by keying on `session_id`.

**E3 - a dead-letter bucket.** A record that fails goes, untouched, to
`s3://lab04-123456789012-errors/errors/<shard>/<sequence>.json`, with metadata
`{'error': "KeyError: 'browse_history'", 'shard': 'shardId-000000000000'}`. That record was `bad1`
from D1. The checkpoint moves past it, so one bad record never blocks the stream, and it is not
lost.

**E4 - another subject.** `--subject databases` landed `works_databases.json` (37 works, 68
authors) and `authors_databases.json` (the first 25 authors, 53 requests in 262 s). The authors file
is now named after the subject (`authors_<subject>.json`), so two subjects on the same day do not
overwrite each other. B5 and Checkpoint B were updated to that name.

## Answers

**1. Batch or streaming?** Part B is **batch**: bounded data (a subject has a known `work_count`),
**pulled** by us, on request, at a time we chose, and finished when the last page arrived. Part C is
**streaming**: unbounded data (sessions keep coming as long as the shop is open). The producer
**pushes** each event into Kinesis as it happens, and the consumer polls it record by record,
continuously.

**2. Pagination in Part B, and how the code knew when to stop.** Twice. (1) The works of the subject:
`offset` moves on by `limit` until `offset >= work_count`, the total the subject endpoint reports.
(2) Each author's works, `/authors/<id>/works.json`: the same loop, stopping at
`offset >= size`, the author's total number of works. In both cases the API's own total is the
stop condition. A page past the end would still answer `200` with an empty list (B2), so the
status code cannot be used.

**3. What does the partition key decide? Why `session_id` and not `country`?** Kinesis hashes the
partition key to choose the **shard**. Records with the same key always go to the same shard, in
order (Exercise 5: `a1` both times in shard 1). `session_id` keeps one session's events together
and in order, and spreads the load evenly across shards because there are many sessions.
`country` has only five values here, and most traffic comes from one or two of them, so it would
make hot shards: one shard full and the others idle. It would also add no ordering we need.
Routing by country is the consumer's job, not the partitioner's.

**4. What did Firehose do in C6, and what did that cost?** It read each destination stream by itself,
**buffered** the records (1 MB or 60 s), and wrote one object per buffer under a dated prefix
(`firehose/YYYY/MM/DD/HH/`). It also has error output (`errors/`) and retries. Without it we would
have to write and run another consumer per stream: shard iterators, batching, file naming,
retries, scaling. The cost of the managed service: less control (fixed buffering and file layout,
only the formats and transformations it supports), latency of up to the buffer interval, paying
per GB, and lock-in to one vendor's API. In this lab moto does not run delivery, so `deliver()`
did that work from the delivery stream's settings.

**5. D1: what is *at least once*, and why does it make duplicates?** Every record is processed **one
or more times**, never zero. The consumer had no checkpoint, so after a restart the only safe place
to start was `TRIM_HORIZON`, everything still in the stream. It read the 60 sessions again
(`read: 61, sent: 60`), and the destination streams then held each session twice. Starting from
`LATEST` instead loses data (D2: 0 records read). At-least-once is the safe choice, and the
duplicates must be handled by a checkpoint (E2) or by an idempotent destination.

**6. Part B is ELT, Part C is ETL.** Part B: **E**xtract from the API, **L**oad the answers untouched
into the raw zone, and **T**ransform later (not in this lab). The raw data can always be
transformed again in a different way. Part C: **E**xtract a record from the source stream,
**T**ransform it in flight (four new fields, a route), then **L**oad it into the chosen stream. In
streaming, the transformation happens between reading and writing because the routing decision
must be made before the record is delivered.
