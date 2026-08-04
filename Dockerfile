# Open-source Spark 4 + Delta. No Databricks, no Unity Catalog, local mode.
# Delta jars are baked in at build time -- never resolved via --packages at
# runtime (Ivy in a container is slow and breaks offline; see claude.md).
ARG SPARK_IMAGE=apache/spark:4.0.0
FROM ${SPARK_IMAGE}

USER root

# claude.md targets Delta 4.1 + the Spark-suffixed artifact. 4.0.0 is the
# combo verified to pull cleanly against apache/spark:4.0.0; bump these two
# args (and SPARK_IMAGE) together to move to 4.1.
ARG DELTA_VERSION=4.0.0
ARG SCALA_BIN=2.13

# Download the Delta jars straight into Spark's jar dir using Python (curl is
# not guaranteed present in the base image; python3 is).
RUN python3 - "$DELTA_VERSION" "$SCALA_BIN" <<'PY'
import os, sys, urllib.request
ver, scala = sys.argv[1], sys.argv[2]
base = "https://repo1.maven.org/maven2/io/delta"
jars = {
    f"delta-spark_{scala}-{ver}.jar": f"{base}/delta-spark_{scala}/{ver}/delta-spark_{scala}-{ver}.jar",
    f"delta-storage-{ver}.jar":       f"{base}/delta-storage/{ver}/delta-storage-{ver}.jar",
}
dst = os.path.join(os.environ["SPARK_HOME"], "jars")
for name, url in jars.items():
    print("fetching", url, flush=True)
    urllib.request.urlretrieve(url, os.path.join(dst, name))
PY

# Python deps: pandas + pyarrow for the pandas_udf (Arrow transport), pytest
# for the isolation gate, duckdb for the read-back. Try the plain install,
# fall back across PEP-668 / missing-pip environments.
RUN python3 -m pip install --no-cache-dir pandas pyarrow pytest duckdb \
 || python3 -m pip install --no-cache-dir --break-system-packages pandas pyarrow pytest duckdb \
 || ( apt-get update && apt-get install -y --no-install-recommends python3-pip \
      && rm -rf /var/lib/apt/lists/* \
      && python3 -m pip install --no-cache-dir --break-system-packages pandas pyarrow pytest duckdb )

# Bake the code in so the image runs standalone; compose also bind-mounts the
# repo over /opt/lab for live iteration.
COPY ghostpickle.py spark_decode.py /opt/lab/
COPY lab /opt/lab/lab

ENV PYTHONPATH=/opt/lab
WORKDIR /opt/lab
