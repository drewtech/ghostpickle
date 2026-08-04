import os
import sys

# Repo root: contains ghostpickle.py, spark_decode.py and the `lab` package.
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
