"""Silver: decode in Spark. Never drop a row, never fail the batch.

Reads the bronze Delta table, runs spark_decode.silver (base64 -> bytes ->
format sniff -> pickle-only UDF -> Delta), writes a silver Delta table, then
asserts the invariants that actually matter. This job is a test: it exits
non-zero if any of them break.
"""
import os
import sys

sys.path.insert(0, "/opt/lab")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_decode import silver

BRONZE = os.environ.get("BRONZE_PATH", "/opt/lab/data/delta/bronze")
SILVER = os.environ.get("SILVER_PATH", "/opt/lab/data/delta/silver")
SILVER_VARIANT = os.environ.get("SILVER_VARIANT_PATH", "/opt/lab/data/delta/silver_variant")
PWNED = "/tmp/PWNED_ghostpickle"


def main():
    spark = SparkSession.builder.appName("ghostpickle-silver").getOrCreate()
    # Ship the decoder to the workers (harmless in local mode, correct in cluster).
    spark.sparkContext.addPyFile("/opt/lab/ghostpickle.py")

    if os.path.exists(PWNED):
        os.remove(PWNED)

    bronze = spark.read.format("delta").load(BRONZE)
    n_in = bronze.count()

    sdf = silver(bronze, raw_col="payload").cache()

    # Write silver WITHOUT the VARIANT column -- that's the robust default.
    core = sdf.drop("payload_variant", "_is_toast_placeholder")
    core.write.format("delta").mode("overwrite").save(SILVER)
    n_out = spark.read.format("delta").load(SILVER).count()

    print("\n== silver ==")
    core.select(
        "id", "kind", "payload_format", "decode_error",
        F.substring("payload_json", 1, 72).alias("payload_json[:72]"),
    ).orderBy("id").show(60, truncate=False)

    # Open question from claude.md: can a Spark 4 VARIANT column round-trip
    # through Delta? Try it; treat failure as data, not a crash.
    try:
        (sdf.where(F.col("payload_variant").isNotNull())
            .select("id", "payload_variant")
            .write.format("delta").mode("overwrite").save(SILVER_VARIANT))
        print(f"VARIANT -> Delta: OK ({SILVER_VARIANT})")
    except Exception as exc:  # noqa: BLE001
        print(f"VARIANT -> Delta: unsupported ({type(exc).__name__}: {exc})")

    # ---------------------------------------------------------------- invariants
    checks = sdf.select(
        "kind", "payload_format", "payload_json", "decode_error",
        "_is_toast_placeholder", "payload_bytes",
    ).collect()
    by_kind = {r["kind"]: r for r in checks}

    problems = []
    if n_out != n_in:
        problems.append(f"row count changed {n_in} -> {n_out}: silver must never drop a row")
    if os.path.exists(PWNED):
        problems.append(f"HOSTILE PICKLE EXECUTED: {PWNED} exists")

    h = by_kind.get("hostile")
    if not (h and h["payload_format"] == "pickle" and h["payload_json"]
            and "os.system" in h["payload_json"] and h["decode_error"] is None):
        problems.append("hostile row should decode to inert os.system data with no error")

    t = by_kind.get("toast_placeholder")
    if not (t and t["_is_toast_placeholder"] and t["payload_bytes"] is None
            and t["payload_format"] is None and t["payload_json"] is None):
        problems.append("TOAST placeholder must be flagged and short-circuited to null")

    c = by_kind.get("client_p4")
    if not (c and c["payload_json"] and '"legacyapp.core.Client"' in c["payload_json"]
            and "Jane" in c["payload_json"]):
        problems.append("client_p4 should ghost-decode to legacyapp.core.Client")

    tr = by_kind.get("truncated")
    if not (tr and tr["payload_format"] == "pickle" and tr["payload_json"] is None
            and tr["decode_error"]):
        problems.append("truncated row should yield null payload + populated decode_error")

    if problems:
        print("\nINVARIANT FAILURES:")
        for p in problems:
            print("   -", p)
        spark.stop()
        sys.exit(1)

    print(f"\nOK: {n_in} in / {n_out} out, no drops, hostile inert, "
          f"TOAST flagged, truncated recovered.")
    spark.stop()


if __name__ == "__main__":
    main()
