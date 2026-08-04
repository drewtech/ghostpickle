"""
Spark side of the bytea decode.

Shape: bronze holds the raw bytes and never fails. Silver decodes. If a blob
can't be decoded you get a null payload and a populated error column - you do
NOT lose the row and you do NOT fail the batch. That's the property that
matters when the corpus is 20 years old and nobody knows what's in it.

Requires ghostpickle.py on the workers:
    spark.sparkContext.addPyFile("ghostpickle.py")
or bake it into the image / install it as a wheel.
"""

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# ---------------------------------------------------------------------------
# Bronze -> typed bytes
# ---------------------------------------------------------------------------
# Debezium JSON with binary.handling.mode=base64 gives you a base64 STRING.
# unbase64() gets you back to BinaryType. This is pure Spark - no UDF, no
# Python worker, and it's where you should stop in bronze.

TOAST_PLACEHOLDER = "__debezium_unavailable_value"


def bronze_to_bytes(df, col="payload"):
    """base64 string column -> BinaryType, with TOAST placeholders flagged
    rather than silently decoded into garbage."""
    return (
        df.withColumn("_is_toast_placeholder", F.col(col) == F.lit(TOAST_PLACEHOLDER))
          .withColumn(
              "payload_bytes",
              F.when(F.col("_is_toast_placeholder"), F.lit(None).cast("binary"))
               .otherwise(F.unbase64(F.col(col))),
          )
    )


# ---------------------------------------------------------------------------
# Format discrimination - also pure Spark, no UDF
# ---------------------------------------------------------------------------
# Cheap enough to do in SQL, so do it in SQL. Only rows that sniff as 'pickle'
# ever touch a Python worker.

def add_format(df, col="payload_bytes"):
    head = F.substring(F.col(col), 1, 1)
    return df.withColumn(
        "payload_format",
        F.when(F.col(col).isNull(), F.lit(None))
         .when(head == F.unhex(F.lit("80")), F.lit("pickle"))
         .when(head == F.lit("<").cast("binary"), F.lit("xml"))
         .when(head.isin(
             F.lit("{").cast("binary"), F.lit("[").cast("binary")), F.lit("json"))
         .when(head.isin(
             F.lit("c").cast("binary"), F.lit("(").cast("binary"),
             F.lit("}").cast("binary"), F.lit("]").cast("binary")),
             F.lit("pickle"))          # protocol 0/1
         .otherwise(F.lit("unknown")),
    )


# ---------------------------------------------------------------------------
# The decode UDF
# ---------------------------------------------------------------------------
# Series->Series pandas UDF. Arrow transport, batch-at-a-time, but the decode
# itself is inherently row-at-a-time Python - there is no vectorised unpickle.
# The win over a plain UDF is purely serialisation, and it's real: ~1.6x on
# Databricks' own numbers, more when you chain UDFs.

@F.pandas_udf(StringType())
def decode_pickle_udf(blobs: pd.Series) -> pd.Series:
    import ghostpickle as gp          # import inside: worker-side, once per batch
    out = []
    for b in blobs:
        if b is None:
            out.append(None)
            continue
        try:
            out.append(gp.decode_to_json(bytes(b)))
        except Exception:
            out.append(None)
    return pd.Series(out, dtype="object")


@F.pandas_udf(StringType())
def decode_error_udf(blobs: pd.Series) -> pd.Series:
    """Separate pass for the error message. Yes, it decodes twice - do this
    only in the lab, or fold both into one UDF returning a struct once you've
    settled the shape."""
    import ghostpickle as gp
    out = []
    for b in blobs:
        if b is None:
            out.append(None)
            continue
        try:
            gp.decode_to_json(bytes(b))
            out.append(None)
        except Exception as exc:
            out.append(f"{type(exc).__name__}: {exc}")
    return pd.Series(out, dtype="object")


@F.pandas_udf(StringType())
def census_udf(blobs: pd.Series) -> pd.Series:
    """Static class census - no execution. Run this over a sample FIRST to
    find out which legacy classes actually appear, and how often."""
    import ghostpickle as gp
    out = []
    for b in blobs:
        out.append(None if b is None else ",".join(sorted(gp.census(bytes(b)))))
    return pd.Series(out, dtype="object")


# ---------------------------------------------------------------------------
# Putting it together
# ---------------------------------------------------------------------------

def silver(df, raw_col="payload"):
    df = bronze_to_bytes(df, raw_col)
    df = add_format(df)
    is_pickle = F.col("payload_format") == "pickle"
    return (
        df.withColumn(
            "payload_json",
            F.when(is_pickle, decode_pickle_udf(F.col("payload_bytes"))),
        )
        .withColumn(
            "decode_error",
            F.when(is_pickle, decode_error_udf(F.col("payload_bytes"))),
        )
        # Spark 4 VARIANT: the natural home for payloads whose shape varies
        # per row. Costs nothing to try, and beats guessing a struct schema.
        .withColumn(
            "payload_variant",
            F.when(F.col("payload_json").isNotNull(),
                   F.expr("parse_json(payload_json)")),
        )
    )


# Class census over a sample - run this before you write any transformation:
#
#   (spark.read.table("bronze.legacy_blobs")
#         .sample(0.01)
#         .transform(lambda d: bronze_to_bytes(d))
#         .withColumn("classes", census_udf("payload_bytes"))
#         .select(F.explode(F.split("classes", ",")).alias("cls"))
#         .groupBy("cls").count()
#         .orderBy(F.desc("count"))
#         .show(200, truncate=False))
