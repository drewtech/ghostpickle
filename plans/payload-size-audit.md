# Payload size: TOAST mechanics, Kafka limits, and the onboarding audit

Production-side notes. This repo's lab runs no Postgres or Kafka, so nothing
here executes locally — it's the reference for onboarding a real table to CDC
without either silent corruption (TOAST placeholder, see
[../claude.md](../claude.md) "Known traps") or a loud pipeline stall
(oversized message).

## TOAST, precisely

Postgres rows live in 8KB pages and a single row can't span pages, so any
row that would exceed `TOAST_TUPLE_THRESHOLD` (~2KB by default — the target
is ~4 rows per page) gets its large attributes squeezed. Two corrections to
the folk version "bytea > 2KB is TOASTed":

1. **It's a row-level threshold, not a column-level one.** A 1.5KB bytea next
   to other wide columns can be pushed out-of-line; the same blob alone in a
   narrow row might stay inline. The blob's own size is one input, not the
   rule.
2. **Compression happens first.** `bytea` defaults to storage `EXTENDED`:
   compress in place (pglz/lz4), and only move to the side TOAST table if
   the row is *still* too big. A 5KB pickle that compresses well can stay
   inline; a 3KB blob of high-entropy data goes out-of-line. Per-column
   override: `ALTER TABLE ... ALTER COLUMN ... SET STORAGE
   PLAIN|EXTENDED|EXTERNAL|MAIN`.

Consequence: you cannot predict TOASTing from `octet_length()` alone, so the
merge logic must handle the Debezium placeholder unconditionally — which
`spark_decode.bronze_to_bytes` already does. The placeholder appears only for
`REPLICA IDENTITY DEFAULT` + an UPDATE that didn't touch the TOASTed column;
if the column *was* written, the real bytes ship normally.

## Kafka size limits, precisely

Three limits stack along the path and must agree:

| Where | Config | Constraint |
|---|---|---|
| Broker/topic | `max.message.bytes` | largest record the topic accepts |
| Connect producer (Debezium) | `max.request.size` | must be ≤ topic limit or produces fail |
| Spark consumer | `max.partition.fetch.bytes` | must be ≥ topic limit or the consumer stalls, unable to fetch |
| Broker replication | `replica.fetch.max.bytes` | must be ≥ topic limit or *replication* stalls on the same message |

The size that counts against these is not the raw blob:

```
message_size ≈ raw_len × 1.33 (base64)  [or × 2.0 in hex mode]
             + Debezium envelope (before/after/source, ~1–4KB)
             × 2 if schemas.enable=true   (we set it false — see claude.md)
```

A 700KB pickle → ~930KB base64 → over a 1MB default topic limit once the
envelope lands. Note UPDATEs can carry `before` *and* `after`; with
`REPLICA IDENTITY FULL` that's the blob twice in one message — another
reason FULL is the wrong fix for the TOAST trap.

**Failure modes are asymmetric.** TOAST-placeholder mishandling is *silent*
(good data overwritten by a sentinel). An oversized message is *loud*:
`RecordTooLargeException`, the Connect source task goes FAILED, the pipeline
stalls until someone intervenes. `errors.tolerance=all` does **not** cover
this — it applies to conversion/transformation errors, not producer send
failures. Loud-and-stalled is annoying but recoverable; it is the better of
the two failure modes.

## Onboarding audit

Run before pointing Debezium at a table. Sampled because `octet_length()`
detoasts (decompresses) each value — drop `TABLESAMPLE` for the definitive
pass, and expect it to cost real I/O on a big table.

```sql
-- 1. Size distribution + projected Kafka message size (base64 + envelope).
--    Adjust the sample %, table/column names, and the 1MB reference limit.
WITH s AS (
  SELECT octet_length(payload)   AS raw_len,     -- true length (detoasts)
         pg_column_size(payload) AS stored_len   -- on-disk length (compressed)
  FROM legacy_blobs TABLESAMPLE SYSTEM (1)
  WHERE payload IS NOT NULL
)
SELECT count(*)                                          AS sampled_rows,
       pg_size_pretty(min(raw_len)::bigint)              AS min,
       pg_size_pretty((percentile_cont(0.5)  WITHIN GROUP (ORDER BY raw_len))::bigint) AS p50,
       pg_size_pretty((percentile_cont(0.99) WITHIN GROUP (ORDER BY raw_len))::bigint) AS p99,
       pg_size_pretty((percentile_cont(0.999) WITHIN GROUP (ORDER BY raw_len))::bigint) AS p999,
       pg_size_pretty(max(raw_len)::bigint)              AS max,
       round(avg(stored_len::numeric / nullif(raw_len,0)), 2) AS avg_compression_ratio,
       count(*) FILTER (WHERE raw_len * 4.0/3 + 4096 > 1024*1024)  AS over_1mb_as_base64,
       count(*) FILTER (WHERE raw_len * 4.0/3 + 4096 > 8*1024*1024) AS over_8mb_as_base64
FROM s;

-- 2. Replica identity ('d' = DEFAULT -> TOAST placeholder trap applies)
--    and whether TOAST is actually in use (side table nonempty).
SELECT c.relname,
       c.relreplident,
       t.relname                              AS toast_table,
       pg_size_pretty(pg_relation_size(t.oid)) AS toast_size
FROM pg_class c
LEFT JOIN pg_class t ON t.oid = c.reltoastrelid
WHERE c.relname = 'legacy_blobs';

-- 3. Storage strategy of the blob column ('x' = EXTENDED, 'e' = EXTERNAL,
--    'm' = MAIN, 'p' = PLAIN).
SELECT attname, attstorage
FROM pg_attribute
WHERE attrelid = 'legacy_blobs'::regclass AND attname = 'payload';
```

What to do with the output:

- **Topic limit** = projected size at max observed × a 2–4× safety factor.
  Sizing to p99 and letting the tail fail is a stall waiting to happen.
- **avg_compression_ratio** near 1.0 means high-entropy payloads (already
  compressed, or pickled binary) — expect out-of-line TOAST at lower raw
  sizes, and no help from Kafka-side compression either.
- **over_*mb_as_base64 > 0** means the tail-risk section below applies now,
  not later.

## The unbounded tail: one monster save blows the pipeline

The audit measures history; it cannot bound the future. A legacy app with an
unconstrained save path can write a payload of any size tomorrow, and one
such row fails the produce and stalls the connector for *every* table it
captures. Mitigation is a ladder — each rung caps what the previous one
can't:

1. **Generous static headroom.** Limits from the audit's max × safety
   factor, not Kafka defaults. Cheap, handles the body of the distribution.
   Practical ceiling ~10MB per message before broker memory/replication-lag
   costs bite — raising limits is not free, so this rung alone can't chase
   an unbounded tail.
2. **Claim-check for the tail.** An SMT on the Connect side that, above a
   threshold, offloads the payload to object storage and ships a pointer in
   its place. This is the only rung that makes "unbounded" survivable —
   the message size becomes O(pointer) no matter what the app saved.
   Downstream, silver treats a claim-check pointer like the TOAST
   placeholder: its own `payload_format` branch, never conflated with
   `unknown`, payload fetched (or left as a reference) explicitly.
3. **Source-side guardrail if the app allows it.** A CHECK constraint or
   app-layer cap on new writes turns "unbounded" into "bounded" at the
   origin. On a 20-year-old app this may be impossible — which is why rung
   2 exists.
4. **Alert on the stall, don't just prevent it.** Connect task status is
   observable; a FAILED source task should page. With a runbook (bump
   limit / claim-check the offending offset / skip with recorded LSN), the
   worst case is a paged stall measured in minutes — not data loss.
5. **Re-run the audit on a schedule.** Size drift is visible months before
   it crosses a limit sized with 2–4× headroom.

## Can you log-and-skip an oversized message?

Yes — but only by intercepting *before* the send, not by tolerating the
failure after it. Two facts drive this:

- **The failure is client-side, not in Postgres.** pgoutput decodes WAL
  server-side and streams giant rows without complaint; the record is
  assembled in the Connect worker JVM, and the produce is what fails. The
  oversized record therefore exists, fully materialized, in a process you
  control before the point of failure.
- **No config flag skips a failed produce.** `errors.tolerance=all` covers
  converter/SMT errors only; the DLQ is sink-side only. A restarted source
  task resumes from its last committed LSN and hits the same record again.
  Manual source-offset surgery past it is documented but hairy.

So the skip has to be an SMT, which runs before the producer: estimate the
serialized size from the payload field's byte length (deterministic —
`ceil(n/3)×4` for base64, plus a roughly-known envelope; the blob dominates),
and above a threshold replace the payload with a sentinel
(`__oversize_payload__`), logging PK + LSN for out-of-band backfill.

This is the TOAST placeholder pattern, self-inflicted on purpose: Debezium
substitutes `__debezium_unavailable_value` when it *can't* give you the
bytes; the SMT substitutes its own sentinel when it *won't*. Downstream
handling is identical — own `payload_format` branch, row never dropped.
Drop-with-sentinel is the cheap rung of the ladder; claim-check (rung 2) is
the same interception point, but saves the bytes to object storage instead
of only logging that they existed.

Implementation notes for the two variants:

- **Content-hash the object key** (`sha256/<digest>`), don't key by
  PK/LSN/time. Connect source tasks are at-least-once — a crash/restart
  replays the same WAL event through the SMT — so the S3 write must be
  idempotent. Content-addressing makes replays write the same bytes to the
  same key: no dupes, no dedup logic, and identical payloads across rows
  dedupe for free. The hash doubles as the lookup key from the
  notebook/decode side.
- **Claim-check puts S3 in the CDC hot path.** If the S3 write fails and
  the SMT throws, the stall is back — now triggered by S3 outages too.
  Compose the variants: bounded retries, then degrade to drop-with-sentinel
  + PK/LSN log rather than fail the task. Claim-check when it can, sentinel
  when it can't, stall never.
- **The decisive tradeoff is value-at-LSN fidelity, not cost.**
  Drop-with-sentinel discards the payload as it existed at that WAL
  position; backfilling by re-querying the source returns the *current*
  value (same caveat as Debezium's re-query post-processor in claude.md),
  so an intervening update loses the historical value permanently.
  Claim-check is lossless. Sentinel-only is acceptable only if
  "current value later" is good enough for these payloads.
- **The pointer flows through `binary.handling.mode` like any other
  bytes** — same detection caveat as the TOAST placeholder. Use a
  distinctive prefix (`__claim_check__:sha256:...`), not bare JSON, so the
  silver format sniff branches it deliberately instead of classifying the
  pointer as `json`.

(Debezium's built-in `column.truncate.to.N.chars` historically applies to
character-typed columns — verify against your version before assuming it
works on `bytea`; default to a custom SMT.)

## So is it too risky?

No — but only because of *which* failure mode this is. The oversized-message
failure is loud, diagnosable, and recoverable: the connector stops at a known
LSN and nothing is lost or corrupted while it waits. Compare the TOAST
placeholder, which silently destroys good data if unhandled — that is the
genuinely dangerous one, and it's already handled. An unbounded input can
never be made *impossible* to exceed a static limit; claim-check (rung 2)
sidesteps the contest entirely by making message size independent of payload
size. With rungs 1–2 in place and 4 as the backstop, a monster save degrades
to "one payload takes the pointer path" — or at very worst a paged stall —
not an outage-with-data-loss. The risk argument against onboarding would
have to rest on the silent failure modes, and those are the ones this repo
exists to close.
