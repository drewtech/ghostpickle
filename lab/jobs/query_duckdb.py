"""DuckDB reads the Spark-written silver Delta table.

This is the query/BI layer in the design: Spark writes Delta, DuckDB reads it
via delta_scan(). Proves the cross-engine story without Databricks. The delta
extension needs a one-time INSTALL (network); if that's unavailable this step
degrades gracefully rather than failing the run.
"""
import os
import sys

SILVER = os.environ.get("SILVER_PATH", "/opt/lab/data/delta/silver")
SILVER_VARIANT = os.environ.get("SILVER_VARIANT_PATH", "/opt/lab/data/delta/silver_variant")

import duckdb  # noqa: E402

con = duckdb.connect()
try:
    con.execute("INSTALL delta; LOAD delta;")
except Exception as exc:  # noqa: BLE001
    print(f"duckdb delta extension unavailable ({exc}); skipping read-back")
    sys.exit(0)

try:
    rows = con.execute(
        f"""
        SELECT id, kind, payload_format,
               substr(payload_json, 1, 60) AS payload_json
        FROM delta_scan('{SILVER}')
        ORDER BY id
        """
    ).fetchall()
except Exception as exc:  # noqa: BLE001
    print(f"duckdb delta_scan failed: {exc}")
    sys.exit(0)

print(f"{'id':>3}  {'kind':<18} {'format':<8} payload_json[:60]")
for rid, kind, fmt, pj in rows:
    print(f"{rid:>3}  {str(kind):<18} {str(fmt or ''):<8} {pj or ''}")
print(f"\nDuckDB read {len(rows)} rows from Spark-written Delta at {SILVER}")

# Open question from claude.md: can DuckDB read a Spark 4 VARIANT column out of
# Delta? Try it against the silver_variant table and report honestly.
if os.path.isdir(SILVER_VARIANT):
    print("\n-- VARIANT read-back --")
    try:
        vrows = con.execute(
            f"SELECT id, payload_variant FROM delta_scan('{SILVER_VARIANT}') ORDER BY id"
        ).fetchall()
        for rid, val in vrows:
            print(f"{rid:>3}  {str(val)[:64]}")
        print(f"DuckDB read {len(vrows)} VARIANT rows OK")
    except Exception as exc:  # noqa: BLE001
        print(f"DuckDB cannot read the Spark VARIANT column: {type(exc).__name__}: {exc}")
