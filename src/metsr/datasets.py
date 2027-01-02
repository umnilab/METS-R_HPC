"""Download, verify and register the larger inputs that are not in the wheel.

Files go to ``~/.metsr/datasets/<name>``, or under ``METSR_HOME``. A dataset
becomes visible only after every file matches its published SHA-256.
"""

from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import time
import urllib.error
import urllib.request

from . import resources
from .errors import DatasetError

_MANIFEST = "dataset.json"
_CHUNK = 1024 * 1024


@lru_cache(maxsize=1)
def _catalog():
    return json.loads((Path(__file__).parent / "datasets.json").read_text(encoding="utf-8"))


def cache_dir():
    """Return the folder that holds downloaded datasets."""
    return resources.user_dir() / "datasets"


def list_available():
    """Describe every published or registered dataset and which version of it is installed."""
    rows = []
    for name, entry in _catalog()["datasets"].items():
        manifest = cache_dir() / name / _MANIFEST
        installed = json.loads(manifest.read_text(encoding="utf-8"))["version"] if manifest.is_file() else None
        rows.append({"name": name, "installed": installed is not None, "installed_version": installed,
                     "bytes": sum(item["bytes"] for item in entry["files"]), "files": len(entry["files"]),
                     **{key: entry[key] for key in ("description", "version", "license", "attribution",
                                                    "redistribution")},
                     "source": _catalog()["repository"]})
    known = {row["name"] for row in rows}
    for manifest in sorted(cache_dir().glob("*/" + _MANIFEST)):
        if manifest.parent.name not in known:
            entry = json.loads(manifest.read_text(encoding="utf-8"))
            rows.append({"name": manifest.parent.name, "installed": True, "installed_version": entry["version"],
                         "files": len(entry["files"]),
                         "bytes": sum(item["bytes"] for item in entry["files"]),
                         **{key: entry.get(key) for key in ("description", "version", "license",
                                                            "attribution", "redistribution", "source")}})
    return rows


def _digest(path):
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        for block in iter(lambda: source.read(_CHUNK), b""):
            digest.update(block)
    return digest.hexdigest()


def _problems(folder, files):
    problems = []
    for item in files:
        path = folder / item["path"]
        if not path.is_file():
            problems.append(f"{item['path']} is missing")
        elif path.stat().st_size != item["bytes"]:
            problems.append(f"{item['path']} has {path.stat().st_size:,} bytes, expected {item['bytes']:,}")
        elif _digest(path) != item["sha256"]:
            problems.append(f"{item['path']} does not match its SHA-256")
    return problems


def verify(name):
    """Recompute checksums for an installed dataset. Returns a list of problems."""
    manifest = cache_dir() / name / _MANIFEST
    if not manifest.is_file():
        raise DatasetError(f"Dataset {name!r} is not installed. Run: metsr datasets download {name}")
    return _problems(manifest.parent, json.loads(manifest.read_text(encoding="utf-8"))["files"])


def path(name):
    """Return the folder of an installed dataset."""
    folder = cache_dir() / name
    if not (folder / _MANIFEST).is_file():
        raise DatasetError(f"Dataset {name!r} is not installed. Run: metsr datasets download {name}")
    return folder


def _fetch(url, target, expected, attempts=3, timeout=30, progress=None):
    """Download one file, checking size and SHA-256 as the bytes arrive."""
    for attempt in range(1, attempts + 1):
        digest, size = hashlib.sha256(), 0
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "metsr-datasets"})
            with urllib.request.urlopen(request, timeout=timeout) as response, open(target, "wb") as output:
                for block in iter(lambda: response.read(_CHUNK), b""):
                    size += len(block)
                    if size > expected["bytes"]:
                        break
                    digest.update(block)
                    output.write(block)
                    if progress:
                        progress(len(block))
            if size < expected["bytes"]:
                raise OSError(f"the connection ended after {size:,} of {expected['bytes']:,} bytes")
        except (OSError, urllib.error.URLError) as exc:
            if attempt == attempts:
                raise DatasetError(f"Could not download {url}: {exc}") from exc
            time.sleep(attempt)
            continue
        if size == expected["bytes"] and digest.hexdigest() == expected["sha256"]:
            return
        if attempt == attempts:
            raise DatasetError(f"{expected['path']}: the download does not match its published SHA-256")


def _install(name, staging, manifest):
    """Swap a complete staging folder into place, keeping the old one until then."""
    (staging / _MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    target, old = cache_dir() / name, None
    if target.exists():
        old = Path(tempfile.mkdtemp(prefix=f".old-{name}-", dir=cache_dir())) / name
        os.replace(target, old)
    try:
        os.replace(staging, target)
    except OSError:
        if old is not None:
            os.replace(old, target)
        raise
    if old is not None:
        shutil.rmtree(old.parent, ignore_errors=True)
    return target


def _staging(name):
    try:
        cache_dir().mkdir(parents=True, exist_ok=True)
        return Path(tempfile.mkdtemp(prefix=f".new-{name}-", dir=cache_dir()))
    except OSError as exc:
        raise DatasetError(f"Cannot write to {cache_dir()}: {exc}. Set METSR_HOME to a writable folder.") from exc


def download(name, *, force=False, base_url=None, progress=None):
    """Download a published dataset and return its folder.

    An installed copy that passes verification is returned without network access.
    A failed download leaves any earlier copy untouched.
    """
    entry = _catalog()["datasets"].get(name)
    if entry is None:
        raise DatasetError(f"Unknown dataset {name!r}. Available: {', '.join(_catalog()['datasets'])}")
    installed = cache_dir() / name
    if not force and (installed / _MANIFEST).is_file():
        manifest = json.loads((installed / _MANIFEST).read_text(encoding="utf-8"))
        if manifest["version"] == entry["version"] and not _problems(installed, entry["files"]):
            return installed
    staging = _staging(name)
    try:
        for item in entry["files"]:
            target = staging / item["path"]
            target.parent.mkdir(parents=True, exist_ok=True)
            _fetch((base_url or _catalog()["base_url"]) + item["path"], target, item, progress=progress)
        return _install(name, staging, {**entry, "source": base_url or _catalog()["repository"]})
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def register(name, folder, *, version="1", description="", license=None, attribution=None,
             redistribution="Not stated", replace=False):
    """Copy a local data folder into the cache so scenarios can find its files.

    Lay the folder out like the repository's ``data`` directory, for example
    ``MyCity/facility/road/my_city.net.xml``.
    """
    folder = Path(folder)
    if not re.fullmatch(r"[a-z0-9][a-z0-9_.-]*", name):
        raise DatasetError("Dataset names use lowercase letters, digits, dots, dashes and underscores")
    if name in _catalog()["datasets"]:
        raise DatasetError(f"{name!r} is a published dataset. Choose another name.")
    if (cache_dir() / name).exists() and not replace:
        raise DatasetError(f"Dataset {name!r} already exists. Pass replace=True to change it.")
    if not folder.is_dir():
        raise DatasetError(f"Not a folder: {folder}")
    staging = _staging(name)
    try:
        files = []
        for source in sorted(item for item in folder.rglob("*") if item.is_file() and not item.is_symlink()):
            relative = source.relative_to(folder)
            target = staging / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
            files.append({"path": relative.as_posix(), "bytes": target.stat().st_size, "sha256": _digest(target)})
        if not files:
            raise DatasetError(f"{folder} contains no files")
        return _install(name, staging, {
            "description": description, "version": str(version), "license": license, "attribution": attribution,
            "redistribution": redistribution, "source": str(folder.resolve()), "files": files})
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def remove(name):
    """Delete an installed dataset."""
    shutil.rmtree(path(name))


def versions():
    """Return ``{name: version}`` for the installed datasets, for run manifests."""
    return {row["name"]: row["installed_version"] for row in list_available() if row["installed"]}
