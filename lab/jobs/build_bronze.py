"""Bronze: raw payloads land as-is and NEVER fail.

Writes a Delta table shaped like Debezium JSON CDC output -- a base64 `payload`
string plus mirrored prod metadata (__change_type, __processed_timestamp). No
decode, no parse, no schema on the payload. That's the bronze contract.
"""
import os
import sys

sys.path.insert(0, "/opt/lab")

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from lab.fixtures import generate

BRONZE = os.environ.get("BRONZE_PATH", "/opt/lab/data/delta/bronze")

_SCHEMA = StructType([
    StructField("id", LongType(), False),
    StructField("source_table", StringType(), True),
    StructField("kind", StringType(), True),
    StructField("payload", StringType(), True),
    StructField("__change_type", StringType(), True),
    StructField("__processed_timestamp", StringType(), True),
])


def main():
    spark = SparkSession.builder.appName("ghostpickle-bronze").getOrCreate()
    rows = generate.bronze_rows()
    data = [
        (r["id"], r["source_table"], r["kind"], r["payload"],
         r["__change_type"], r["__processed_timestamp"])
        for r in rows
    ]
    df = spark.createDataFrame(data, schema=_SCHEMA)
    df.write.format("delta").mode("overwrite").save(BRONZE)

    print(f"\nbronze: {df.count()} rows -> {BRONZE}")
    df.select("id", "source_table", "kind").orderBy("id").show(50, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
