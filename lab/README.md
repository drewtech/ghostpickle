# ghostpickle lab

A self-contained Spark 4 + Delta lab for the one experiment that matters:
decoding legacy `bytea` payloads (Python pickle) whose defining classes are
gone. **No Databricks, no Kafka, no Postgres** — the CDC pipeline is
scaffolding (see [../claude.md](../claude.md)); this lab isolates the decode.

## Run it

```bash
docker compose run --rm lab
```

That builds the image (Spark 4 + Delta jars baked in, `pandas`/`pyarrow`/
`duckdb`/`pytest`) and runs four gates end to end:

1. **Isolation unit tests** — pickle legacy-app objects in a subprocess where
   `legacyapp` exists, decode them here where it doesn't. Covers protocols 0/2/4/5,
   a py2 old-style `INST` stream, py2 module renames, a hostile pickle,
   truncated/empty/non-pickle input, and the TOAST placeholder.
2. **Bronze Delta** — payloads land as base64 strings + prod-mirrored metadata,
   exactly like Debezium JSON output. Raw, never decoded. (`data/delta/bronze`)
3. **Silver Delta** — `spark_decode.silver` decodes *in Spark*: base64→bytes,
   pure-SQL format sniff, pickle-only pandas UDF. Asserts the invariants
   (no dropped rows, hostile stays inert, TOAST short-circuited, truncated
   recovers to `decode_error`) and **exits non-zero if any break**.
   (`data/delta/silver`)
4. **DuckDB read-back** — `delta_scan()` over the Spark-written table, proving
   the cross-engine query path.

Just the fast gate, no Spark:

```bash
docker compose run --rm lab python3 -m pytest -q lab/isolated
```

## The isolation property

`lab/fixtures/generate.py` writes a `legacyapp` package into a temp dir and
pickles instances in a **subprocess** with that dir on `PYTHONPATH`. The parent
— and every Spark job — never has `legacyapp` importable, so `find_class` is
forced down the Ghost path for real. `test_isolation_property_holds` asserts
this; if `legacyapp` ever became importable the suite would prove nothing.
(`legacyapp` is a stand-in name — rename it freely.)

## Layout

| Path | Role |
|---|---|
| `fixtures/generate.py` | isolated fixture generation + bronze rows |
| `jobs/build_bronze.py` | write the bronze Delta table |
| `jobs/build_silver.py` | decode in Spark, write silver, assert invariants |
| `jobs/query_duckdb.py` | DuckDB read-back over `delta_scan()` |
| `isolated/test_decode.py` | the isolation correctness suite |
| `entrypoint.sh` | the four gates, in order |

## Versions

Pinned via build args in `Dockerfile` / `docker-compose.yml`: `SPARK_IMAGE`,
`DELTA_VERSION`, `SCALA_BIN`. Default is Spark 4.0.0 + Delta 4.0.0 (the combo
that pulls cleanly). Bump all three together to move to 4.1.
