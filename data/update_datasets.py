"""Update the digests in src/metsr/datasets.json for a commit that is on GitHub.

    python data/update_datasets.py COMMIT

Add new files to the JSON by their path below data/ first. Sizes and digests come from
Git, because a checkout on Windows can have other line ends than a download.
"""

import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "src" / "metsr" / "datasets.json"


def git(*arguments):
    return subprocess.run(["git", *arguments], cwd=ROOT, check=True, capture_output=True).stdout


def main(commit):
    revision = git("rev-parse", commit).decode().strip()
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    for name, dataset in manifest["datasets"].items():
        files = []
        for item in dataset["files"]:
            content = git("cat-file", "blob", f"{revision}:data/{item['path']}")
            files.append({"path": item["path"], "bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()})
        if files != dataset["files"]:
            dataset["files"], dataset["version"] = files, revision[:7]
            print(f"{name}: changed")
    manifest["base_url"] = manifest["base_url"].replace(manifest["revision"], revision)
    manifest["revision"] = revision
    MANIFEST.write_text(json.dumps(manifest, indent=1, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])
