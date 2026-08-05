# Plan: XML census

Status: **not started**. See [../claude.md](../claude.md), "Open questions" —
proprietary XML format has no parser yet.

## Why

`sniff()` and `add_format()` already classify a `payload_format` of `xml`, but
nothing downstream does anything with those rows — no census, no decode. Per
claude.md's own rule ("Census before transformation... tells you whether
you're facing 12 classes or 4,000"), a decoder shouldn't get written before a
census has run over a real sample. That's blocked today: the only XML in the
repo is a one-line placeholder fixture (`lab/fixtures/generate.py`,
`XML_BLOB = b'<record><client id="1"/></record>'`) used to exercise format
sniffing, not a sample of the actual proprietary format.

## Prerequisite

**Get a real sample of XML-format `bytea` rows before writing `census_xml`
against anything but the placeholder fixture.** Everything below is designed
against unknowns (tag vocabulary, nesting, namespace usage) and should be
revisited once real data is in hand.

## Design

`census_xml(blob) -> set[str]`, stdlib only (`xml.parsers.expat` — the parser
`ElementTree` sits on top of), mirroring `census()`'s contract: report
structure, execute/resolve/fetch nothing.

```python
import xml.parsers.expat

def census_xml(blob: bytes) -> set[str]:
    """Static scan of an XML blob: tag paths + attribute names. Never resolves
    an external entity, never expands a DTD-declared one, never touches
    text content. Mirrors census(): report what's there, touch nothing
    dangerous.

    Aborts the instant a DOCTYPE shows up. There's no legitimate reason a
    bytea column needs a redefinable entity table, and that's exactly where
    XXE and billion-laughs bombs live -- refusing to go further is cheaper
    and safer than trying to parse a DTD carefully.
    """
    found: set[str] = set()
    path: list[str] = []

    class _Abort(Exception):
        pass

    def start_element(name, attrs):
        path.append(name)
        p = "/".join(path)
        found.add(p)
        for attr in attrs:
            found.add(f"{p}/@{attr}")

    def end_element(_name):
        path.pop()

    def start_doctype(doctype_name, _system_id, _public_id, _has_internal_subset):
        found.add(f"__doctype__:{doctype_name}")
        raise _Abort  # stop before any <!ENTITY ...> in the subset is even seen

    def external_entity_ref(_context, _base, _system_id, _public_id):
        # Belt-and-suspenders: expat won't fetch anything unless this handler
        # says to. Make the refusal explicit rather than relying on the
        # implicit "no handler set" default.
        found.add("__external_entity_ref__")
        return 0

    parser = xml.parsers.expat.ParserCreate()
    parser.StartElementHandler = start_element
    parser.EndElementHandler = end_element
    parser.StartDoctypeDeclHandler = start_doctype
    parser.ExternalEntityRefHandler = external_entity_ref

    try:
        parser.Parse(blob, True)
    except _Abort:
        pass
    except xml.parsers.expat.ExpatError as exc:
        found.add(f"__scan_error__:{exc}")
    return found
```

### Design notes

- **Paths, not bare tags** (`record/client/@id`, not `client`). Same reasoning
  as `STACK_GLOBAL` needing real stack/memo simulation instead of "last two
  string literals" in the pickle census — two `<client>` elements in different
  structural positions are probably different things, and flat tag counting
  would conflate them.
- **Attribute names only, never values, never text content.** Same restraint
  as the pickle census, which reports `module.Name` refs but never digs into
  instance state. Census answers "what shapes exist," not "what's in them."
  Values are a `decode_xml()`-time concern once a decoder exists.
- **DOCTYPE is a hard stop, not something to parse through.** This is the XML
  analog of the hostile-pickle test case (`os.system` decoding to inert
  JSON) — needs its own fixture in `lab/isolated/`
  (`<!DOCTYPE foo [<!ENTITY x "...">]>`), same treatment as `HOSTILE` and
  `TOAST_PLACEHOLDER` getting their own branch instead of falling into
  `unknown`.
- **Namespace-blind for now.** Plain `ParserCreate()` doesn't resolve `xmlns`
  prefixes to URIs — `ns1:client` shows up as a literal string. Fine for a
  frequency census; revisit if a real decode path gets built and the corpus
  turns out to use namespaces.

## Rollout steps

1. Get a real sample of XML-format `bytea` rows (blocks everything else).
2. Add `census_xml()` to `ghostpickle.py`, next to `census()`.
3. Add a DOCTYPE-bomb fixture to `lab/fixtures/generate.py` and a test in
   `lab/isolated/test_decode.py` (abort behavior, no entity expansion, no
   external fetch attempted).
4. Add `census_xml_udf` to `spark_decode.py`, copied from `census_udf`,
   pointed at `payload_format == "xml"` rows. The frequency-analysis half
   (explode + `groupBy("cls").count()`) is already format-agnostic.
5. Run census over the real sample. Decide, from actual output, whether the
   corpus is small enough to hand-write a decoder against or needs the same
   "which 20 shapes cover 95%" triage pickle got.
6. Only then: design `decode_xml()`. Out of scope for this plan.
7. Update `claude.md`'s "Open questions" once step 1 unblocks — right now it
   just says "no parser written yet"; should link here once this is underway.
