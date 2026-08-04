"""Fixture generation for the ghostpickle Spark lab.

The whole point is ISOLATION. The legacy-app classes live in a package
(`legacyapp.core`, `legacyapp.forms`) that exists *only* inside a throwaway
subprocess. Nothing in this process -- nor in the Spark jobs that later
decode the blobs -- can `import legacyapp`, so the decode is forced down the
Ghost path for real, exactly as it will be against 20-year-old blobs whose
defining modules are long gone.

A test that can import the classes proves nothing. See claude.md, "Testing".

Public surface:
    ghost_blobs()   -> {label: raw pickle bytes} built in the isolated subprocess
    bronze_rows()   -> list of dicts shaped like Debezium JSON output (base64 payload)
    plus the hand-built raw streams: PY2_INST, PY2_RENAME, HOSTILE, ...
"""
# NOTE: `legacyapp` is a stand-in name for the real legacy application; swap it
# for whatever you like -- the isolation property only needs the module to be
# un-importable at decode time.
from __future__ import annotations

import base64
import datetime
import json
import os
import subprocess
import sys
import tempfile

# ---------------------------------------------------------------------------
# The "real" legacy-app classes -- written to disk only inside the subprocess.
# ---------------------------------------------------------------------------
_APP_CORE = '''\
import datetime
from decimal import Decimal


class Address(object):
    def __init__(self, street="", suburb="", postcode=""):
        self.street = street
        self.suburb = suburb
        self.postcode = postcode


class Money(object):
    def __init__(self, amount="0.00", currency="AUD"):
        self.amount = Decimal(amount)
        self.currency = currency


class Client(object):
    def __init__(self, client_id=0, name="", dob=None, addresses=None, balance=None):
        self.client_id = client_id
        self.name = name
        self.dob = dob
        self.addresses = addresses if addresses is not None else []
        self.balance = balance
        self.audit = datetime.datetime(2019, 3, 14, 9, 30, 0)
        self.legacy_note = b"imported \\xa9 2003"   # bytes -> exercises the b64 branch


class LegacyRef(object):
    """__reduce__ returns (callable, args) so the REDUCE path runs the class
    (and therefore __init__), which is how the decoder captures __args__.
    Contrast with the default NEWOBJ path used by protocol 2+ for Client,
    where __new__ is called directly and newargs are intentionally dropped."""

    def __init__(self, target_id=0):
        self.target_id = target_id

    def __reduce__(self):
        return (self.__class__, (self.target_id,))
'''

# The subprocess entrypoint: import legacyapp.core, pickle instances at every
# protocol we care about, emit {label: base64} as JSON on stdout->file.
_WORKER = '''\
import base64
import datetime
import json
import pickle
import sys

from legacyapp.core import Address, Money, Client, LegacyRef


def a_client():
    return Client(
        client_id=42,
        name="Jane D\\u00edaz",
        dob=datetime.date(1974, 6, 2),
        addresses=[Address("1 Pier St", "Fremantle", "6160"),
                   Address("PO Box 9", "Perth", "6000")],
        balance=Money("15340.55", "AUD"),
    )


out = {}
for proto in (0, 2, 4, 5):
    out["client_p%d" % proto] = base64.b64encode(
        pickle.dumps(a_client(), protocol=proto)).decode()
    out["ref_p%d" % proto] = base64.b64encode(
        pickle.dumps(LegacyRef(777), protocol=proto)).decode()

with open(sys.argv[1], "w") as fh:
    json.dump(out, fh)
'''


def ghost_blobs():
    """Pickle legacy objects in a subprocess where `legacyapp` IS importable,
    and return the raw bytes to a caller where it is NOT."""
    with tempfile.TemporaryDirectory() as tmp:
        pkg = os.path.join(tmp, "legacyapp")
        os.makedirs(pkg)
        open(os.path.join(pkg, "__init__.py"), "w").close()
        with open(os.path.join(pkg, "core.py"), "w") as fh:
            fh.write(_APP_CORE)
        worker = os.path.join(tmp, "_worker.py")
        with open(worker, "w") as fh:
            fh.write(_WORKER)

        out = os.path.join(tmp, "blobs.json")
        env = dict(os.environ, PYTHONPATH=tmp)
        subprocess.run([sys.executable, worker, out], env=env, check=True)
        with open(out) as fh:
            encoded = json.load(fh)
    return {label: base64.b64decode(v) for label, v in encoded.items()}


# ---------------------------------------------------------------------------
# Hand-built raw streams. These can't come from a modern pickler.
# ---------------------------------------------------------------------------

# Debezium's default sentinel for a TOASTed bytea it couldn't read at this LSN.
# In base64 handling mode it arrives as this literal string, NOT base64.
TOAST_PLACEHOLDER = "__debezium_unavailable_value"

# Python 2 old-style class instance (protocol 0, INST opcode). No modern
# pickler emits this; the decoder's INST path has to be tested with bytes.
PY2_INST = (
    b"(ilegacyapp.forms\nPolicy\n"
    b"p0\n(dp1\nS'policy_no'\np2\nS'AX-1002'\np3\nsb."
)

# Python 2 new-style instance (protocol 0). References copy_reg / __builtin__,
# the py2 names -- exercises _compat_pickle IMPORT/NAME mapping *before* the
# allowlist check.
PY2_RENAME = (
    b"ccopy_reg\n_reconstructor\np0\n"
    b"(clegacyapp.core\nClient\np1\nc__builtin__\nobject\np2\nNtp3\nRp4\n"
    b"(dp5\nS'name'\np6\nS'Bob'\np7\nsb."
)

# The security test: a pickle that WOULD run os.system on a naive loads().
# Must decode to inert data and touch nothing.
HOSTILE = b"cos\nsystem\n(S'touch /tmp/PWNED_ghostpickle'\ntR."

JSON_BLOB = b'{"format":"json","v":1}'
XML_BLOB = b'<record><client id="1"/></record>'
NONPICKLE = b"\x89PNG\r\n\x1a\n not a pickle at all"


def bronze_rows():
    """Rows shaped like Debezium JSON output (binary.handling.mode=base64):
    a `payload` string column plus mirrored prod metadata. One row per
    fixture, covering every branch silver has to survive."""
    gb = ghost_blobs()
    good_p4 = gb["client_p4"]
    truncated = good_p4[: max(4, len(good_p4) // 2)]

    now = datetime.datetime.now(datetime.timezone.utc).isoformat()

    def b64(raw: bytes) -> str:
        return base64.b64encode(raw).decode()

    rows = []

    def add(table, kind, payload):
        rows.append({
            "id": len(rows) + 1,
            "source_table": table,
            "kind": kind,
            "payload": payload,
            "__change_type": "insert",
            "__processed_timestamp": now,
        })

    for label, blob in gb.items():
        table = "legacyapp.clients" if label.startswith("client") else "legacyapp.refs"
        add(table, label, b64(blob))

    for kind, blob in [
        ("py2_inst", PY2_INST),
        ("py2_rename", PY2_RENAME),
        ("hostile", HOSTILE),
        ("json", JSON_BLOB),
        ("xml", XML_BLOB),
        ("nonpickle", NONPICKLE),
        ("truncated", truncated),
    ]:
        add("legacyapp.mixed", kind, b64(blob))

    # TOAST placeholder is NOT base64 -- it arrives as the literal sentinel.
    add("legacyapp.clients", "toast_placeholder", TOAST_PLACEHOLDER)

    return rows


if __name__ == "__main__":
    # Quick manual peek: python3 lab/fixtures/generate.py
    for r in bronze_rows():
        preview = r["payload"][:48]
        print(f'{r["id"]:>2}  {r["kind"]:<18} {r["source_table"]:<15} {preview}')
