#!/usr/bin/env python3
"""Provision the pinned CPU adapter in an explicitly selected fresh directory."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import urllib.request
import venv


def sha(path):
    value = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(chunk)
    return value.hexdigest()


def validate_inventory(inventory):
    """Reject incomplete pins before creating a runtime or downloading bytes."""
    for spec in inventory["packages"]:
        artifact = spec["artifacts"][0]
        if type(artifact.get("size")) is not int or artifact["size"] <= 0:
            raise ValueError("Missing positive wheel size: " + spec["name"])
        if len(artifact.get("sha256", "")) != 64:
            raise ValueError("Missing wheel digest: " + spec["name"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--destination", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True,
                        help="Model source directory containing models/fmcib-model_weights.torch and literature-other/fmcib_task3.pkl")
    args = parser.parse_args()
    destination = args.destination.absolute()
    ancestor = destination
    while not ancestor.exists():
        ancestor = ancestor.parent
    if shutil.disk_usage(ancestor).free < 6 * 1024 ** 3:
        raise SystemExit("Refusing Torch provisioning: at least 6 GiB free are required (8 GiB recommended).")
    if destination.exists():
        raise SystemExit("Choose a fresh destination; this script never overwrites a runtime.")
    package = Path(__file__).resolve().parents[1]
    inventory = json.loads((package / "inst/capabilities/locks/foundation-pai-cpu.json").read_text())
    validate_inventory(inventory)
    if sys.version_info[:2] != (3, 11):
        raise SystemExit("Use CPython 3.11 for the hash-pinned pod runtime.")
    destination.mkdir(parents=True)
    wheelhouse = destination / "wheelhouse"
    wheelhouse.mkdir()
    for package_spec in inventory["packages"]:
        artifact = package_spec["artifacts"][0]
        target = wheelhouse / artifact["filename"]
        print("Fetching pinned " + artifact["filename"], flush=True)
        # These are explicit pinned package URLs, never a floating pip resolver.
        with urllib.request.urlopen(artifact["url"], timeout=120) as source, open(target, "wb") as out:
            remaining = artifact["size"]
            while remaining:
                data = source.read(min(1024 * 1024, remaining))
                if not data:
                    break
                out.write(data)
                remaining -= len(data)
            if remaining or source.read(1):
                raise RuntimeError("Package byte count mismatch: " + artifact["filename"])
        if sha(target) != artifact["sha256"]:
            raise RuntimeError("Package digest mismatch: " + artifact["filename"])
    environment = destination / "venv"
    venv.create(environment, with_pip=True)
    python = environment / "bin/python"
    subprocess.run([str(python), "-m", "pip", "install", "--no-cache-dir", "--no-index", "--no-deps", "--require-hashes",
                    "--find-links", str(wheelhouse), "-r",
                    str(package / "inst/capabilities/locks/foundation-pai-cpu.txt")], check=True, timeout=900)
    subprocess.run([str(python), "-m", "pip", "check"], check=True, timeout=60)
    recipe = json.loads((package / "inst/capabilities/recipes/fmcib-pai-ct-v1.json").read_text())
    sources = {"model_weights.torch": args.evidence / "models/fmcib-model_weights.torch",
               "task3.pkl": args.evidence / "literature-other/fmcib_task3.pkl"}
    for item in recipe["files"]:
        source = sources[item["path"]].resolve(strict=True)
        if source.stat().st_size != item["size"] or sha(source) != item["sha256"]:
            raise RuntimeError("Transferred model artifact failed its audited pin")
        item["url"] = source.as_uri()
    models = destination / "models"
    recipe_path = models / "sources/fmcib/pai-ct-v1.json"
    recipe_path.parent.mkdir(parents=True)
    recipe_path.write_text(json.dumps(recipe, indent=2))
    subprocess.run([str(python), str(package / "inst/python/dsimaging_model_bundles.py"), "install",
                    "--root", str(models), "--provider", "fmcib", "--task", "pai-ct-v1"], check=True, timeout=900)
    # Free all installer copies after the complete model/runtime pass their pins.
    shutil.rmtree(wheelhouse)
    print(json.dumps(dict(python=str(python), models=str(models),
                          next="run_pai_parity.py --evidence ... --models ... --output ..."), indent=2))


if __name__ == "__main__":
    main()
