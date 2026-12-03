#!/usr/bin/env python3
"""Create a local build context from two immutable 0.7.0 source revisions.

Does not download, build, push or tag images. Both platform flavours consume
this one source lock; administrator-selected base images must be digest pinned.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-repo", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--client-repo", type=Path, required=True)
    parser.add_argument("--server-revision", required=True)
    parser.add_argument("--client-revision", required=True)
    parser.add_argument("--rock-base", required=True)
    parser.add_argument("--armadillo-base", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        raise ValueError("Build context must be a new directory")
    for value in (args.server_revision, args.client_revision):
        if not re.fullmatch(r"[a-f0-9]{40}", value):
            raise ValueError("Source revisions must be full immutable commit IDs")
    for value in (args.rock_base, args.armadillo_base):
        if not re.fullmatch(r".+@sha256:[a-f0-9]{64}", value):
            raise ValueError("Platform bases must be immutable sha256 image references")
    descriptions = {}
    for name, repo, revision in (("dsImaging", args.server_repo, args.server_revision),
                                 ("dsImagingClient", args.client_repo, args.client_revision)):
        description = subprocess.check_output(["git", "-C", str(repo), "show", revision + ":DESCRIPTION"], text=True)
        if not re.search(r"^Version: 0\.7\.0\s*$", description, re.MULTILINE):
            raise ValueError(name + " source is not release 0.7.0")
        descriptions[name] = (repo, revision)
    args.output.mkdir(parents=True)
    release = dict(schema_version=1, release="0.7.0", sources={},
                   platform_bases={"rock": args.rock_base, "armadillo": args.armadillo_base},
                   flavours=["resource-file", "resource-s3-parquet", "radiomics-cpu", "segmentation-gpu"])
    for name, (repo, revision) in descriptions.items():
        archive = args.output / (name + "_0.7.0.tar.gz")
        with archive.open("wb") as handle:
            subprocess.run(["git", "-C", str(repo), "archive", "--format=tar.gz",
                            "--prefix=" + name + "/", revision], stdout=handle, check=True)
        release["sources"][name] = dict(commit=revision, archive=archive.name,
            sha256=hashlib.sha256(archive.read_bytes()).hexdigest())
    # Recipe itself comes from the same immutable server revision.
    for filename in ("Dockerfile", "install-flavour.R", "flavours.json"):
        content = subprocess.check_output(["git", "-C", str(args.server_repo), "show",
                                           args.server_revision + ":deployment/" + filename])
        (args.output / filename).write_bytes(content)
    (args.output / "wheelhouse").mkdir()
    (args.output / "release.json").write_text(json.dumps(release, indent=2) + "\n")
    print(args.output / "release.json")


if __name__ == "__main__":
    main()
