# ghostpickle + lab

`ghostpickle.py` is the actual deliverable: an unpickler that safely decodes
legacy `bytea` payloads whose classes may no longer exist, without ever
executing attacker-controlled code. It's under active development. `lab/` is a
docker-compose harness that exercises/demos/tests it — nothing in `lab/` is
itself the thing being built.

**The pipeline is scaffolding. The experiment is decoding legacy `bytea` payloads
in Spark.** Don't gold-plate the ingestion side; do take the decode seriously.

## Why this exists

Production runs on Databricks: Debezium Postgres CDC -> Kafka -> medallion
(bronze/silver/gold), Unity Catalog, DLT + Structured Streaming, dbt on gold.
The flagship app stores most of its data in `bytea` columns holding one
of three formats: Python pickle, a proprietary XML, or JSON. Working out how to
decode those safely and at scale is the open problem. This lab is where that
gets figured out without burning cluster time or waiting 7 minutes for a
pipeline to start.

**This repo's lab does not run Postgres, Debezium, or Kafka** — no CDC
infrastructure is stood up. `lab/fixtures/generate.py` synthesizes bronze rows
shaped like Debezium's CDC JSON output (base64 payload + mirrored metadata
columns) directly, so bronze -> silver -> DuckDB can be exercised in seconds
without waiting on brokers or connectors. The Postgres/Kafka/Debezium details
below describe the production system this lab stands in for — useful context
for shaping the fixtures realistically, not components running in
`docker-compose.yml`.

## Stack and versions

Pin these. Version drift between Spark and Delta is the single biggest source of
wasted time in this kind of setup.

| Component | Version | Notes |
|---|---|---|
| Spark | 4.0.x or 4.1.x | Java 17 required. **Currently pinned to `apache/spark:4.0.0`** in the Dockerfile |
| Delta | 4.1+ target, **4.0.0 currently pinned** | Use the suffixed artifact: `delta-spark_4.1_2.13` once on 4.1. Spark 3.5 support is dropped from 4.1 onward. Bump `DELTA_VERSION`/`SCALA_BIN`/`SPARK_IMAGE` together in the Dockerfile to move |
| Postgres | 16+ | Production only — not run in this lab. `wal_level=logical`, `bytea_output=hex` (Debezium only supports hex) |
| Kafka Connect | `confluentinc/cp-kafka-connect` + `debezium/debezium-connector-postgresql` | Production only — not run in this lab. Build a custom image; stock Debezium images lack the converters |
| DuckDB | current | `delta` extension left experimental in May 2026 — now has writes, time travel, Unity Catalog |

Bake all Spark jars into the image. Do **not** use `--packages` at runtime; Ivy
resolution in a container is slow and breaks offline.

Run Spark in local mode. A master/worker split in compose buys nothing here and
doubles the debugging surface.

## Architecture decisions (and why — don't silently reverse these)

**Spark writes Delta, not DuckDB.** DuckDB is an embedded single-writer DB;
Spark->DuckDB means serialised JDBC writes and file-lock fights. More
importantly, writing Delta keeps MERGE semantics, CDF, checkpointing and time
travel identical to prod. DuckDB is the query/BI layer over `delta_scan()`, and
the place to test `dbt-duckdb` against gold models.

**JSON converter, not Avro.** Avro isn't what's being tested. Kafka Connect
`BYTES` -> `JsonConverter` -> base64 string is lossless, so binary integrity
holds. Set `binary.handling.mode=base64` (or `hex` while debugging — being able
to eyeball `8004` and know it's pickle protocol 4 is worth the bytes).

**`schemas.enable=false`.** Inline Connect schemas roughly double an already
base64-inflated payload. Define the envelope struct in `from_json` instead.

**No Schema Registry.** Open-source Spark has no Confluent Schema Registry
integration in `from_avro` — that's Databricks-only. ABRiS is the usual answer
but is pinned tightly to Spark versions and awkward from PySpark. Avoided
entirely by dropping Avro. If Avro comes back: strip the 5-byte wire prefix
(magic byte + 4-byte schema ID) and use built-in `from_avro`, and be aware it
treats the supplied schema as the *writer* schema, so mixed-version batches need
grouping by schema ID in `foreachBatch`.

## Known traps

### TOAST (highest priority — this silently corrupts data)

`bytea` columns over ~2KB are TOASTed (approximately — the threshold is
row-level and compression-first; see
[plans/payload-size-audit.md](plans/payload-size-audit.md) for the precise
mechanics, which is why the placeholder must be handled unconditionally
rather than predicted from column length). With `REPLICA IDENTITY DEFAULT`, an
UPDATE that doesn't touch the bytea emits `__debezium_unavailable_value`
instead of the value, and a DELETE has no TOAST columns in `before` at all.
Merge that into silver naively and you overwrite good data with a sentinel.

The lab should deliberately reproduce this: TOASTed bytea column, replica
identity left at DEFAULT, update a sibling column.

Options: `REPLICA IDENTITY FULL` (WAL + CPU cost, bad at production scale), consumer
skips placeholder columns on merge (the one that scales), or Debezium's
post-processor that re-queries the source (returns *current* value, not the
value at that LSN).

Property is `unavailable.value.placeholder` in current Debezium
(`toasted.value.placeholder` in older docs). In `bytes` handling mode the
placeholder arrives as the bytes of the literal, so detection must account for
the encoding mode.

Give the placeholder its own branch in format classification. It currently falls
into `unknown` alongside genuine corruption, and those are different problems —
one is pipeline config, one is data.

### Python 2 pickles

The app's age makes these near-certain. Three separate traps:

1. **Module renames.** py2 pickles say `copy_reg`, `__builtin__`, `exceptions`.
   A `find_class` override intercepts *before* pickle applies its own
   compatibility mapping. Apply `_compat_pickle.IMPORT_MAPPING` and
   `NAME_MAPPING` yourself, **first thing**, before the allowlist check —
   otherwise `copy_reg._reconstructor` gets ghosted and every protocol-0 pickle
   decodes into nested junk.
2. **8-bit strings.** Default `encoding='latin-1'`; it's required for py2
   datetime/date/time. `encoding='bytes'` is the alternative but turns every
   dict key into bytes.
3. **Old-style classes.** Protocol 0/1 emits `INST`, a different code path
   (`klass(*args)` when args present, else `klass.__new__(klass)`). Stubs must
   survive both. Test it separately from the `REDUCE`/`NEWOBJ` path.

### Census scanning

Protocol 4+ uses `STACK_GLOBAL`, which pops module and name off the stack rather
than carrying them as opcode arguments — and the module string is usually a memo
reference. Tracking "the last two string literals" produces confidently wrong
answers (reports attribute names as module names). Needs a small stack + memo
simulation. Already fixed in `ghostpickle.census`; don't regress it.

### Message size

Production-only concern — this lab has no Kafka topic to size. base64 is +33%,
hex is +100%, on top of blobs that may already be hundreds of KB. In prod,
raise `max.message.bytes` (topic), `max.request.size` (Connect producer),
`max.partition.fetch.bytes` (Spark consumer) — and `replica.fetch.max.bytes`,
or broker replication stalls on the same message the producer just cleared.

Size limits from an audit of the actual table, not defaults — and an
unconstrained app save path can exceed any static limit, so the tail needs a
claim-check, not a bigger number. Audit queries, projected-size math, the
mitigation ladder, and the risk assessment live in
[plans/payload-size-audit.md](plans/payload-size-audit.md).

## Code

- `ghostpickle.py` — the decoder. Tested.
  - `census(blob)` — static opcode scan, lists referenced classes, never executes
  - `sniff(blob)` — magic-byte format discriminator
  - `decode(blob)` / `decode_to_json(blob)` — unpickle into plain dicts
  - `protocol(blob)` — pickle protocol version
- `spark_decode.py` — Spark wiring. Row-level path tested, Spark API surface not.

### How the decoder works

`find_class` never imports anything outside `ALLOWED`. Unknown classes get a
generated stub with a tolerant `__new__`/`__init__` and a `__setstate__` that
captures state, then a normaliser flattens to
`{'__class__': 'legacyapp.core.Client', ...fields}`.

This is also the security control. `pickle.loads` on untrusted input is arbitrary
code execution; here a hostile `os.system(...)` pickle decodes to inert data:

```
census: ['os.system']
decoded: {"__class__": "os.system", "__args__": ["touch /tmp/PWNED"]}
did it run? False
```

Extend `ALLOWED` only with things you've read the source of. Everything in there
now (`copyreg._reconstructor`, `_codecs.encode`, datetime, Decimal, collections)
exists to make output clean, not to make decoding possible.

## Conventions

- **Bronze never fails.** Raw bytes land as-is. No decode, no parse, no schema.
- **Silver decodes, and never drops a row.** Undecodable blob -> null payload +
  populated `decode_error` column. Never fail the batch.
- **Only pickle rows touch Python.** base64 decode and format sniffing are pure
  Spark expressions. Route on `payload_format` before any UDF.
- **Census before transformation.** Run the static class census over a sample
  and group by frequency before writing any decode logic. It tells you whether
  you're facing 12 classes or 4,000, and which 20 cover 95% of rows.
- **Mirror prod metadata columns** where it's cheap: `__change_type`,
  `__processed_timestamp` (UTC). Silver is merge-on-key current-state, not an
  append-only change log.

## Testing

The decoder's correctness test is an **isolation test**: pickle objects in one
process, decode them in a process where the defining module is not importable.
A test that can import the classes proves nothing. See `lab/isolated/`.

Cover, at minimum: protocols 0/2/4/5, a hand-built py2 `INST` stream, a hostile
pickle, truncated input, empty input, non-pickle input, and the TOAST
placeholder.

## Open questions

- ~~Can DuckDB read a Spark 4 VARIANT column out of Delta?~~ **Yes, verified in
  `lab/`.** Spark 4 writes VARIANT to Delta 4.0 fine (`variantType` table
  feature), and DuckDB's `delta_scan()` reads it back as structs — no gap in
  the query/BI layer. See `lab/jobs/query_duckdb.py`.
- Is one UDF returning a struct (payload + error) meaningfully faster than the
  current two-pass approach? Current code decodes twice — lab-only shortcut.
- Proprietary XML format: no parser written yet. Needs the same
  census-then-decode treatment. See [plans/xml-census.md](plans/xml-census.md)
  for the `census_xml()` design and rollout steps — blocked on getting a real
  sample of XML-format rows, not on implementation effort.
- Does a stub-based unpickler round-trip cleanly enough to reconstruct real
  legacy objects, or does too much live in `__reduce__` overrides?