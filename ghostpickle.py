"""
ghostpickle - decode legacy pickles whose classes you don't have.

Three things live here:

  census(blob)      static scan. Lists every class/function the pickle
                    references, WITHOUT executing anything. Use this first,
                    over a sample of your corpus, to find out what you're
                    dealing with.

  sniff(blob)       cheap magic-byte format discriminator:
                    'pickle' | 'xml' | 'json' | 'unknown'

  decode(blob)      unpickle into plain dicts/lists/scalars. Unknown classes
                    become {'__class__': 'module.Name', ...state} instead of
                    being imported and instantiated.

The security property: find_class never imports anything outside ALLOWED,
so no attacker-controlled code path exists. Reduce ALLOWED further if you
want to be stricter; extend it only with things you've read the source of.
"""

from __future__ import annotations

import io
import json
import pickle
import pickletools
from pickle import _compat_pickle
import datetime as _dt
from decimal import Decimal as _Decimal
from typing import Any

# ---------------------------------------------------------------------------
# 1. Static census - no execution
# ---------------------------------------------------------------------------

_GLOBAL_OPS = {"GLOBAL", "INST", "STACK_GLOBAL", "OBJ"}
_STR_OPS = {
    "SHORT_BINUNICODE", "BINUNICODE", "UNICODE",
    "SHORT_BINSTRING", "BINSTRING", "STRING",
}


def census(blob: bytes) -> set[str]:
    """Every 'module.Name' the pickle stream refers to. Never executes.

    Tracks string literals through the memo so STACK_GLOBAL (protocol 4+)
    resolves correctly even when the module name is a memo reference.
    """
    found: set[str] = set()
    stack: list[Any] = []
    memo: dict[Any, Any] = {}
    _OPAQUE = object()
    try:
        for op, arg, _pos in pickletools.genops(blob):
            n = op.name
            if n in _STR_OPS:
                stack.append(arg if isinstance(arg, str) else _OPAQUE)
            elif n == "MEMOIZE":
                if stack:
                    memo[len(memo)] = stack[-1]
            elif n in ("PUT", "BINPUT", "LONG_BINPUT"):
                if stack:
                    memo[arg] = stack[-1]
            elif n in ("GET", "BINGET", "LONG_BINGET"):
                stack.append(memo.get(arg, _OPAQUE))
            elif n == "STACK_GLOBAL":
                name = stack.pop() if stack else _OPAQUE
                module = stack.pop() if stack else _OPAQUE
                if isinstance(module, str) and isinstance(name, str):
                    found.add(f"{module}.{name}")
                stack.append(_OPAQUE)
            elif n in ("GLOBAL", "INST") and isinstance(arg, str):
                found.add(arg.replace(" ", ".", 1))
                stack.append(_OPAQUE)
            else:
                stack.append(_OPAQUE)
    except Exception as exc:  # truncated / not a pickle
        found.add(f"__scan_error__:{type(exc).__name__}")
    return found


def protocol(blob: bytes) -> int | None:
    """Pickle protocol version, or None if it isn't a pickle."""
    try:
        for op, arg, _pos in pickletools.genops(blob):
            if op.name == "PROTO":
                return arg
            break  # PROTO is always first when present
    except Exception:
        return None
    return 0  # no PROTO opcode => protocol 0 or 1


# ---------------------------------------------------------------------------
# 2. Format sniffing
# ---------------------------------------------------------------------------

def sniff(blob: bytes) -> str:
    if not blob:
        return "empty"
    if blob[:1] == b"\x80":              # protocol 2+
        return "pickle"
    head = blob.lstrip()[:1]
    if head in (b"<",):
        return "xml"
    if blob[:3] == b"\xef\xbb\xbf":      # UTF-8 BOM, almost certainly XML
        return "xml"
    if head in (b"{", b"["):
        return "json"
    # protocol 0/1 pickles start with an opcode char: c ( } ] N V S I l d etc.
    if blob[:1] in (b"c", b"(", b"}", b"]", b"N", b"V", b"S", b"I", b"l", b"d", b"("):
        return "pickle" if protocol(blob) is not None else "unknown"
    return "unknown"


# ---------------------------------------------------------------------------
# 3. Ghost unpickling
# ---------------------------------------------------------------------------

# Things we WILL import, because we've decided they're safe and they make the
# output dramatically cleaner. Everything else becomes a Ghost.
ALLOWED: dict[str, set[str]] = {
    "builtins": {"object", "set", "frozenset", "bytearray", "complex"},
    "copyreg": {"_reconstructor"},
    "_codecs": {"encode"},
    "collections": {"OrderedDict", "defaultdict"},
    "datetime": {"datetime", "date", "time", "timedelta", "timezone"},
    "decimal": {"Decimal"},
}


class Ghost:
    """Stand-in for a class we refuse to import."""

    _path = "?"

    def __new__(cls, *args, **kwargs):
        return object.__new__(cls)

    def __init__(self, *args, **kwargs):
        self._ghost_args = args
        self._ghost_kwargs = kwargs

    def __setstate__(self, state):
        self._ghost_state = state

    def __repr__(self):
        return f"<Ghost {self._path}>"

    # containers pickled via append/extend/setitem hooks
    def append(self, item):
        self.__dict__.setdefault("_ghost_items", []).append(item)

    def extend(self, items):
        self.__dict__.setdefault("_ghost_items", []).extend(items)

    def __setitem__(self, key, value):
        self.__dict__.setdefault("_ghost_map", {})[key] = value


_ghost_cache: dict[str, type] = {}


def _ghost_for(module: str, name: str) -> type:
    path = f"{module}.{name}"
    cls = _ghost_cache.get(path)
    if cls is None:
        cls = type(f"Ghost_{name}", (Ghost,), {"_path": path})
        _ghost_cache[path] = cls
    return cls


class GhostUnpickler(pickle.Unpickler):
    def find_class(self, module, name):
        # Python 2 pickles say copy_reg/__builtin__/exceptions. Normalise
        # BEFORE the allowlist check, or every py2 pickle ghosts its
        # reconstructor and the output turns to mush.
        # (the C Unpickler doesn't expose .proto, and the mappings are keyed
        # on py2-only names, so applying them unconditionally is safe)
        module, name = _compat_pickle.NAME_MAPPING.get(
            (module, name), (module, name))
        module = _compat_pickle.IMPORT_MAPPING.get(module, module)
        if name in ALLOWED.get(module, ()):
            return super().find_class(module, name)
        return _ghost_for(module, name)

    def persistent_load(self, pid):
        # Legacy persistent IDs, if any, become inert markers
        return {"__persistent_id__": pid}


def _plain(obj: Any, depth: int = 0, max_depth: int = 60) -> Any:
    if depth > max_depth:
        return "__max_depth__"
    if isinstance(obj, Ghost):
        out: dict[str, Any] = {"__class__": obj._path}
        state = getattr(obj, "_ghost_state", None)
        if isinstance(state, dict):
            for k, v in state.items():
                out[_key(k)] = _plain(v, depth + 1, max_depth)
        elif state is not None:
            out["__state__"] = _plain(state, depth + 1, max_depth)
        for k, v in obj.__dict__.items():
            if k.startswith("_ghost_"):
                continue
            out[_key(k)] = _plain(v, depth + 1, max_depth)
        args = getattr(obj, "_ghost_args", ())
        if args:
            out["__args__"] = [_plain(a, depth + 1, max_depth) for a in args]
        items = obj.__dict__.get("_ghost_items")
        if items is not None:
            out["__items__"] = [_plain(i, depth + 1, max_depth) for i in items]
        gmap = obj.__dict__.get("_ghost_map")
        if gmap is not None:
            out["__map__"] = {
                _key(k): _plain(v, depth + 1, max_depth) for k, v in gmap.items()
            }
        return out
    if isinstance(obj, dict):
        return {_key(k): _plain(v, depth + 1, max_depth) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set, frozenset)):
        return [_plain(v, depth + 1, max_depth) for v in obj]
    if isinstance(obj, bytes):
        # py2 str that didn't survive latin-1 decoding cleanly
        try:
            return obj.decode("utf-8")
        except UnicodeDecodeError:
            return {"__bytes_b64__": __import__("base64").b64encode(obj).decode()}
    if isinstance(obj, (str, int, float, bool)) or obj is None:
        return obj
    if isinstance(obj, (_dt.datetime, _dt.date, _dt.time)):
        return obj.isoformat()
    if isinstance(obj, _dt.timedelta):
        return obj.total_seconds()
    if isinstance(obj, _Decimal):
        return str(obj)
    return {"__repr__": repr(obj), "__type__": type(obj).__name__}


def _key(k: Any) -> str:
    if isinstance(k, bytes):
        return k.decode("latin-1")
    return k if isinstance(k, str) else repr(k)


def decode(blob: bytes, encoding: str = "latin-1") -> Any:
    """Unpickle to plain Python. encoding='latin-1' is what you want for
    pickles written by Python 2 (8-bit str instances)."""
    up = GhostUnpickler(io.BytesIO(blob), encoding=encoding, errors="replace")
    return _plain(up.load())


def decode_to_json(blob: bytes, encoding: str = "latin-1") -> str:
    return json.dumps(decode(blob, encoding), default=str, ensure_ascii=False)