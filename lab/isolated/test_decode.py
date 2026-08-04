"""The decoder's correctness test is an ISOLATION test.

The legacy-app classes were pickled in a subprocess where `legacyapp` existed.
Here it does not, so every decode below runs the real Ghost path -- the same
path prod takes against modules that no longer ship. If `legacyapp` were
importable, none of this would prove anything (see claude.md, "Testing").

Run: python3 -m pytest -q lab/isolated
"""
import importlib
import os

import ghostpickle as gp
from lab.fixtures import generate

PWNED = "/tmp/PWNED_ghostpickle"


def test_isolation_property_holds():
    """The invariant the whole suite rests on: legacyapp is genuinely gone."""
    try:
        importlib.import_module("legacyapp.core")
    except ModuleNotFoundError:
        return
    raise AssertionError("legacyapp.core is importable -- isolation is broken, "
                         "these tests would prove nothing")


def test_client_ghost_roundtrip_all_protocols():
    blobs = generate.ghost_blobs()
    for proto in (0, 2, 4, 5):
        d = gp.decode(blobs[f"client_p{proto}"])
        assert d["__class__"] == "legacyapp.core.Client", proto
        assert d["client_id"] == 42, proto
        assert d["name"] == "Jane Díaz", proto
        assert d["dob"] == "1974-06-02", proto            # datetime.date -> real
        assert len(d["addresses"]) == 2, proto
        assert d["addresses"][0]["__class__"] == "legacyapp.core.Address", proto
        assert d["addresses"][0]["suburb"] == "Fremantle", proto
        assert d["balance"]["__class__"] == "legacyapp.core.Money", proto
        assert d["balance"]["amount"] == "15340.55", proto   # Decimal -> real -> str


def test_reduce_args_captured_all_protocols():
    """LegacyRef reconstructs via callable(*args); __init__ runs, args survive."""
    blobs = generate.ghost_blobs()
    for proto in (0, 2, 4, 5):
        d = gp.decode(blobs[f"ref_p{proto}"])
        assert d["__class__"] == "legacyapp.core.LegacyRef", proto
        assert d["__args__"] == [777], proto


def test_py2_oldstyle_inst_stream():
    d = gp.decode(generate.PY2_INST)
    assert d["__class__"] == "legacyapp.forms.Policy"
    assert d["policy_no"] == "AX-1002"


def test_py2_module_rename_before_allowlist():
    """copy_reg/__builtin__ must map to copyreg/builtins BEFORE the allowlist
    check, or the reconstructor ghosts and the object turns to mush."""
    d = gp.decode(generate.PY2_RENAME)
    assert d["__class__"] == "legacyapp.core.Client"
    assert d["name"] == "Bob"


def test_hostile_pickle_is_inert():
    if os.path.exists(PWNED):
        os.remove(PWNED)
    assert gp.census(generate.HOSTILE) == {"os.system"}
    d = gp.decode(generate.HOSTILE)
    assert d["__class__"] == "os.system"
    assert d["__args__"] == ["touch /tmp/PWNED_ghostpickle"]
    assert not os.path.exists(PWNED), "HOSTILE PICKLE EXECUTED"


def test_truncated_input_fails_cleanly():
    blobs = generate.ghost_blobs()
    good = blobs["client_p4"]
    bad = good[: len(good) // 2]
    assert gp.sniff(bad) == "pickle"          # still looks like a pickle
    try:
        gp.decode(bad)
    except Exception:
        return
    raise AssertionError("expected truncated pickle to raise")


def test_sniff_covers_the_formats():
    assert gp.sniff(b"") == "empty"
    assert gp.sniff(generate.JSON_BLOB) == "json"
    assert gp.sniff(generate.XML_BLOB) == "xml"
    assert gp.sniff(generate.NONPICKLE) == "unknown"
    assert gp.sniff(generate.PY2_INST) == "pickle"
    # TOAST placeholder must NOT be mistaken for a pickle -- it gets its own
    # branch upstream in Spark; here it simply isn't a pickle.
    assert gp.sniff(generate.TOAST_PLACEHOLDER.encode()) == "unknown"
