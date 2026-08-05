# ghostpickle

```
    .-~~~-.
   /  o o  \           _                _          _      _    _
  |     ~   |    __ _ | |_   ___   ___ | |_  _ __ (_) __ | |__| |  ___
  |  .   .  |   / _` || ' \ / _ \ (_-< |  _|| '_ \| |/ _|| / /| | / -_)
  |    .    |   \__, ||_||_|\___/ /__/  \__|| .__/|_|\__||_\_\|_| \___|
  | .    .  |   |___/                       |_|
  |   .     |
  (  .   .  )   decode the dead. execute nothing.
   \/\/\/\/\/
```

Decode legacy `bytea` payloads — Python pickle, mostly — whose defining
classes no longer exist, without ever executing attacker- or
who-knows-what-controlled code. `ghostpickle.py` is the decoder;
`spark_decode.py` wires it into Spark; `lab/` is a self-contained Docker Compose
lab that proves both actually work. No Databricks, no Kafka, no Postgres — see
[claude.md](claude.md) for the full design rationale.

## Prerequisites

- Docker + Docker Compose (`docker compose version` should work)
- Nothing else. Spark, Delta, pandas, DuckDB, pytest all live inside the image.

## Run it

```bash
docker compose run --rm lab
```

First run builds the image (pulls `apache/spark:4.0.0`, ~1.6GB, bakes in the
Delta jars) — a couple of minutes. After that it's cached; reruns start in
seconds. This one command runs four gates in order and **stops at the first
failure**:

1. **Isolation unit tests** (no Spark, <1s) — pickle legacy-app objects in a
   subprocess where the defining module exists, decode them in this process
   where it doesn't. Covers pickle protocols 0/2/4/5, a Python-2 old-style
   `INST` stream, Python-2 module renames, a hostile pickle that would run
   `os.system(...)` under a naive `pickle.loads`, truncated/empty/non-pickle
   input, and the Debezium TOAST placeholder.
2. **Bronze Delta** — 16 fixture rows written as base64 payload strings +
   mirrored prod metadata, shaped like Debezium CDC JSON output. Raw, never
   decoded.
3. **Silver Delta** — `spark_decode.silver` decodes *in Spark*: base64→bytes
   and format-sniff in pure SQL, then a pandas UDF for pickle rows only. Also
   writes a Delta table with a Spark 4 VARIANT column. Asserts the invariants
   that matter (no row dropped, hostile stays inert, TOAST short-circuited to
   null, truncated input recovers to a populated `decode_error`) and **exits
   non-zero if any of them break** — this stage is a test, not just a build.
4. **DuckDB read-back** — reads the Spark-written Delta table via
   `delta_scan()`, including the VARIANT column, proving the query/BI layer
   works without Databricks or Unity Catalog.

## What you should see

A table of every fixture row and how it decoded, e.g.:

```
== silver ==
+---+-----------------+--------------+------------------------------------------+------------------------------------------------------------------------+
|id |kind             |payload_format|decode_error                              |payload_json[:72]                                                       |
+---+-----------------+--------------+------------------------------------------+------------------------------------------------------------------------+
|1  |client_p0        |pickle        |NULL                                      |{"__class__": "legacyapp.core.Client", "client_id": 42, "name": "Jane Dí|
|11 |hostile          |pickle        |NULL                                      |{"__class__": "os.system", "__args__": ["touch /tmp/PWNED_ghostpickle"]}|
|15 |truncated        |pickle        |UnpicklingError: pickle data was truncated|NULL                                                                    |
|16 |toast_placeholder|NULL          |NULL                                      |NULL                                                                    |
+---+-----------------+--------------+------------------------------------------+------------------------------------------------------------------------+

OK: 16 in / 16 out, no drops, hostile inert, TOAST flagged, truncated recovered.
```

followed by the DuckDB read-back of the same table, then:

```
ALL DONE -- Delta tables are under ./data/delta/
```

Note row 11: a pickle that would call `os.system("touch /tmp/PWNED_ghostpickle")`
under plain `pickle.loads` instead decodes to inert JSON data. Stage 3 already
asserts this file never appears and fails the whole run otherwise — you can
also check by hand in a fresh container (`/tmp` isn't bind-mounted, so check
*inside* the container, not the host):

```bash
docker compose run --rm --entrypoint bash lab -c "
  python3 -m pytest -q lab/isolated -k hostile
  ls /tmp/PWNED_ghostpickle 2>&1   # -> No such file or directory
"
```

## Explore the output yourself

Delta tables land under `./data/delta/` on the host (bind-mounted, so they
survive the container exiting). Query them directly with DuckDB — no Spark
needed for reads:

```bash
docker compose run --rm lab python3 -c "
import duckdb
con = duckdb.connect()
con.execute('INSTALL delta; LOAD delta;')
con.sql(\"SELECT id, kind, payload_format, payload_json FROM delta_scan('data/delta/silver') ORDER BY id\").show()
"
```

Or drop into a shell in the same environment the jobs run in:

```bash
docker compose run --rm --entrypoint bash lab
# now inside the container, e.g.:
python3 -m pytest -v lab/isolated
python3 lab/jobs/query_duckdb.py
```

## Just the fast gate

Skip Spark entirely and run only the isolation tests (~0.1s):

```bash
docker compose run --rm lab python3 -m pytest -v lab/isolated
```

## Start over

```bash
docker compose run --rm --entrypoint rm lab -rf /opt/lab/data
```

(The Spark container runs as root, so the Delta output under `./data/` is
root-owned — remove it via the container rather than `rm -rf data` on the host.)

## Layout

| Path | Role |
|---|---|
| [ghostpickle.py](ghostpickle.py) | the decoder — `census`, `sniff`, `decode`, `protocol` |
| [spark_decode.py](spark_decode.py) | Spark wiring — bronze→silver, the decode UDFs |
| [lab/](lab/) | the Docker Compose test lab (see [lab/README.md](lab/README.md) for internals) |
| [claude.md](claude.md) | design rationale, known traps, open questions |

More detail on the lab's internals (the isolation property, per-file roles,
version pinning) is in [lab/README.md](lab/README.md).
