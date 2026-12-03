#!/usr/bin/env python3
"""Explicit administrator prefetch; dry-run by default, verified bytes only.

Usage: python tools/fetch-capability-artifacts.py radiomics-cpu /srv/wheelhouse
Add --download to authorize network and --max-bytes to bound retained bytes.
This tool is never called by configure, package load, prepare or an analyst.
"""
import argparse
import hashlib
import json
from pathlib import Path
import urllib.request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lock", choices=("radiomics-cpu", "segmentation-threshold", "segmentation-monai-cpu", "segmentation-monai-cuda124"))
    parser.add_argument("directory", type=Path)
    parser.add_argument("--download", action="store_true")
    parser.add_argument("--max-bytes", type=int, default=512 * 1024 * 1024)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1] / "inst" / "capabilities" / "locks"
    inventories = [json.loads((root / (name + ".json")).read_text()) for name in ("build", args.lock)]
    # Inventories are already targeted to Linux x86_64 CPython 3.11.
    packages = {p["name"]: p for inventory in inventories for p in inventory["packages"]}
    artifacts = [p["artifacts"][0] for p in packages.values()]
    print(json.dumps({"artifacts": len(artifacts), "known_bytes": sum(a.get("size", 0) for a in artifacts),
                      "unknown_sizes": [a["filename"] for a in artifacts if "size" not in a],
                      "download": args.download}, indent=2))
    if not args.download:
        return
    args.directory.mkdir(parents=True, exist_ok=True)
    retained = sum(p.stat().st_size for p in args.directory.iterdir() if p.is_file())
    for artifact in artifacts:
        target = args.directory / artifact["filename"]
        if target.exists():
            if hashlib.sha256(target.read_bytes()).hexdigest() != artifact["sha256"]:
                raise RuntimeError("Existing artifact hash mismatch: " + target.name)
            continue
        temporary = target.with_name(target.name + ".partial")
        if temporary.exists():
            raise RuntimeError("Remove incomplete prior artifact before retrying: " + str(temporary))
        sha = hashlib.sha256()
        size = 0
        try:
            with urllib.request.urlopen(artifact["url"], timeout=30) as source, temporary.open("xb") as output:
                if not source.geturl().startswith("https://"):
                    raise RuntimeError("Artifact redirected outside HTTPS")
                while True:
                    block = source.read(1024 * 1024)
                    if not block:
                        break
                    size += len(block)
                    if retained + size > args.max_bytes:
                        raise RuntimeError("Prefetch byte budget exceeded")
                    sha.update(block)
                    output.write(block)
            if sha.hexdigest() != artifact["sha256"] or ("size" in artifact and size != artifact["size"]):
                raise RuntimeError("Artifact integrity mismatch: " + target.name)
            temporary.rename(target)
            retained += size
        finally:
            temporary.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
