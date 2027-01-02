"""Adapt the locally mirrored v8 METS-R viewer to the simulator's v9 records."""

import re


def patch_binary_v9(script):
    """Extend the known viewer/worker contracts, retaining v1-v8 decoding.

    The worker's reader carries the chunk version so each vehicle decoder can
    consume the new roadId without depending on minified function names. Raw
    downloaded bundles remain in the cache; only the served copies are patched.
    Already updated viewers pass through unchanged.
    """
    worker = "Unsupported METS-R binary schema version" in script
    frontend = "Unsupported trajectory schema version" in script
    if not (worker or frontend):
        return script
    versions = re.compile(r"\[1,\s*3,\s*5,\s*6,\s*7,\s*8\]")
    if not versions.search(script):
        # An upstream v9 decoder needs no compatibility adaptation.
        if re.search(r"\[1,\s*3,\s*5,\s*6,\s*7,\s*8,\s*9(?:,\s*\d+)*\]", script):
            return script
        raise RuntimeError("METS-R viewer binary version contract changed; refresh the viewer assets.")
    patched, version_count = versions.subn("[1,3,5,6,7,8,9]", script)
    if version_count != 1:
        raise RuntimeError("METS-R viewer binary version declaration is ambiguous.")
    if worker:
        identifier = r"[A-Za-z_$][\w$]*"
        version_read = re.compile(
            rf"(?P<version>{identifier})=(?P<reader>{identifier})\.int32\(\),"
            rf"(?P<manifest_version>{identifier})=Number\((?P<manifest>{identifier})\.version\)"
        )
        patched, read_count = version_read.subn(
            lambda match: f"{match['version']}={match['reader']}._metsrBinaryVersion="
                          f"{match['reader']}.int32(),{match['manifest_version']}="
                          f"Number({match['manifest']}.version)",
            patched,
        )
        road_field = re.compile(
            rf"(?P<fields>{identifier})\.(?:vehicleClass|energy)\.push\("
            rf"(?P<reader>{identifier})\.(?:int32|float32)\(\)\),"
            rf"(?P=fields)\.roadId\.push\(null\)"
        )
        patched, road_count = road_field.subn(
            lambda match: match[0][:-len("null)")] +
                          f"{match['reader']}._metsrBinaryVersion>=9?{match['reader']}.int32():null)",
            patched,
        )
        if (read_count, road_count) != (1, 3):
            raise RuntimeError("METS-R viewer vehicle decoder contract changed; refresh the viewer assets.")
    return patched
