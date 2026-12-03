#!/usr/bin/env python3
"""Installed request_v1 entry point for the dsImaging scientific runners.

The server supplies an immutable, complete admitted input archive. No source
registry, credential store, DSHPC_CFG variables, or shared filesystem paths are
consulted while a request is active. The declared inventory authenticates every
payload file; the site publisher separately validates its scientific meaning.
"""
import argparse
import contextlib
import hashlib
import importlib
import json
import os
import shutil
from pathlib import Path
import sys
import tarfile
import tempfile

MODULES = {
    "dsimaging_extract", "dsimaging_seg_totalseg", "dsimaging_seg_lungmask",
    "dsimaging_seg_ct_threshold", "dsimaging_seg_nnunet", "dsimaging_seg_monai",
    "dsimaging_dicom_convert", "dsimaging_preprocess", "dsimaging_mask_ops",
    "dsimaging_qc_metrics", "dsimaging_rt_convert", "dsimaging_rt_dose",
    "dsimaging_qc_visuals", "dsimaging_spatial", "dsimaging_wsi_tile",
    "dsimaging_embeddings",
}


def unpack_cohort(archive, root):
    with tarfile.open(archive, "r:") as source:
        members = source.getmembers()
        if len(members) > 100000:
            raise RuntimeError("Imaging input archive exceeds its file budget")
        names = set()
        for member in members:
            parts = Path(member.name).parts
            if (member.name.startswith("/") or "\\" in member.name or
                    not parts or any(part in ("", ".", "..") for part in parts) or
                    not (member.isfile() or member.isdir()) or member.name in names):
                raise RuntimeError("Imaging input archive is not confined")
            names.add(member.name)
        for member in members:
            target = root.joinpath(member.name)
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True, mode=0o700)
                continue
            target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            with source.extractfile(member) as src, open(target, "xb") as dst:
                for block in iter(lambda: src.read(1024 * 1024), b""):
                    dst.write(block)
            target.chmod(0o600)


def hydrate(value, root):
    if isinstance(value, dict):
        return {key: hydrate(item, root) for key, item in value.items()}
    if isinstance(value, list):
        return [hydrate(item, root) for item in value]
    if isinstance(value, str) and value.startswith("@bundle/"):
        relative = value[len("@bundle/"):]
        if not relative or Path(relative).is_absolute() or ".." in Path(relative).parts:
            raise RuntimeError("Imaging input route is not confined")
        return str(root / relative)
    return value


def write_inventory(output, module):
    # Per-case segmentation manifests also cross the archive boundary. Their
    # old worker-absolute paths cannot survive staging into a later request.
    segmentation = output / "seg_manifest.json"
    if segmentation.exists():
        document = json.loads(segmentation.read_text())
        def relative(value):
            path = Path(value)
            if not path.is_absolute(): path = output / path
            path = path.resolve(strict=True)
            return path.relative_to(output.resolve()).as_posix()
        for sample in document.get("samples", {}).values():
            if sample.get("primary_mask"):
                sample["primary_mask"] = relative(sample["primary_mask"])
            if sample.get("mask_dir"):
                sample["mask_dir"] = relative(sample["mask_dir"])
            if sample.get("mask_files"):
                sample["mask_files"] = [relative(p) for p in sample["mask_files"]]
        segmentation.write_text(json.dumps(document, sort_keys=True))
    files = []
    for path in sorted(output.rglob("*")):
        if path.is_symlink():
            raise RuntimeError("Imaging outputs cannot contain links")
        if path.is_file():
            digest = hashlib.sha256()
            with path.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
            files.append({"file": path.relative_to(output).as_posix(),
                          "sha256": digest.hexdigest(), "size": path.stat().st_size})
    if not files:
        raise RuntimeError("Imaging runner produced no output")
    with tarfile.open(output / "dsimaging_payload.tar", "w", format=tarfile.USTAR_FORMAT) as archive:
        for entry in files:
            path = output / entry["file"]
            info = archive.gettarinfo(str(path), arcname=entry["file"])
            info.uid = info.gid = 0
            info.uname = info.gname = ""
            info.mtime = 0
            info.mode = 0o600
            with path.open("rb") as stream:
                archive.addfile(info, stream)
    for path in list(output.iterdir()):
        if path.name != "dsimaging_payload.tar":
            if path.is_dir():
                shutil.rmtree(path)
            else:
                path.unlink()
    (output / "dsimaging_inventory.json").write_text(json.dumps({
        "schema_version": 1, "module": module, "files": files,
    }, sort_keys=True), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--module", required=True, choices=sorted(MODULES))
    parser.add_argument("--request", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    request = json.loads(Path(args.request).read_text(encoding="utf-8"))
    # jsonlite serializes R's empty list as []; it is the SDK's valid empty
    # parameter map. Non-empty arrays remain invalid.
    params = request.get("params")
    if params == []:
        params = {}
    if request.get("schema_version") != 1 or not isinstance(params, dict):
        raise RuntimeError("Unsupported imaging request schema")
    cohort = request["inputs"]["cohort"]
    if cohort.get("kind") != "imaging_cohort":
        raise RuntimeError("Invalid imaging input kind")
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="imaging-cohort-", dir=output.parent) as tmp:
        root = Path(tmp)
        unpack_cohort(cohort["path"], root)
        payload = hydrate(json.loads((root / "context.json").read_text()), root)
        if payload.get("schema_version") != 1 or not isinstance(payload.get("config"), dict):
            raise RuntimeError("Invalid imaging cohort schema")
        config = payload["config"]
        config.update(params)
        previous = request["inputs"].get("previous")
        input_dir = str(root)
        if previous:
            prior_inventory = request["inputs"].get("previous_inventory")
            if not prior_inventory:
                raise RuntimeError("Upstream imaging inventory is missing")
            previous_root = root / "previous"
            previous_root.mkdir(mode=0o700)
            unpack_cohort(previous["path"], previous_root)
            expected = json.loads(Path(prior_inventory["path"]).read_text())["files"]
            actual = {p.relative_to(previous_root).as_posix() for p in previous_root.rglob("*") if p.is_file()}
            if actual != {entry["file"] for entry in expected}:
                raise RuntimeError("Upstream imaging payload does not match its inventory")
            for entry in expected:
                path = previous_root / entry["file"]
                digest = hashlib.sha256()
                with path.open("rb") as stream:
                    for block in iter(lambda: stream.read(1024 * 1024), b""):
                        digest.update(block)
                if path.stat().st_size != entry["size"] or digest.hexdigest() != entry["sha256"]:
                    raise RuntimeError("Upstream imaging payload failed integrity verification")
            input_dir = str(previous_root)
        # These roots refer only to verified files unpacked from this request.
        if config.get("model_root"):
            os.environ["DSIMAGING_MODELS"] = config["model_root"]
            os.environ["DSIMAGING_MODEL_REGISTRY"] = config["model_registry"]
        import dsimaging_utils
        dsimaging_utils.install_request(config, payload.get("context"), input_dir)
        argv = [args.module, "--input", input_dir, "--output", str(output)]
        flags = {
            "dsimaging_extract": [("settings_file", "--settings")],
            "dsimaging_seg_totalseg": [("task", "--task")],
            "dsimaging_seg_lungmask": [("model_name", "--model")],
            "dsimaging_seg_nnunet": [("model_name", "--model")],
            "dsimaging_seg_monai": [("bundle_name", "--bundle")],
            "dsimaging_preprocess": [("operations", "--operations")],
            "dsimaging_spatial": [("operations", "--operations")],
            "dsimaging_mask_ops": [("operation", "--operation")],
        }
        for key, flag in flags.get(args.module, []):
            if config.get(key) is not None:
                argv.extend([flag, str(config[key])])
        sys.argv = argv
        # Domain runner progress may include private per-case values. Only a
        # neutral success marker is emitted by this installed bridge.
        with open(os.devnull, "w") as sink, contextlib.redirect_stdout(sink):
            importlib.import_module(args.module).main()
        write_inventory(output, args.module)
    print("dsImaging request completed")


if __name__ == "__main__":
    main()
