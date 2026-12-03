#!/usr/bin/env python3
"""Offline TotalSegmentator 1.5.7 / 1.5-mm inference (nnU-Net v1).

The upstream API performs canonical reorientation, cubic image resampling to
1.5 mm, five fold-0 models without mirroring, nearest-neighbour label resampling,
and restoration of the input orientation/affine. Both the combined official
104-label mask and individual organ masks remain private worker artifacts.
"""
import argparse
import json
import os
from pathlib import Path
import sys
import tempfile

from dsimaging_model_bundles import prepare_inference, disable_provider_downloads
from dsimaging_utils import (IMAGE_EXTS, cfg, cfg_bool, mapped_sample_files, package_versions,
                             sample_token, validate_input_file,
                             write_collection_output_manifest)


def write_native_outputs(image, segmentation, output, label_map, roi_subset=None):
    """Validate geometry and write deterministic masks; also used by smoke tests."""
    import nibabel as nib
    import numpy as np
    source = nib.load(str(image))
    if source.shape != segmentation.shape or not np.allclose(
            source.affine, segmentation.affine, rtol=0, atol=1e-4):
        raise ValueError("TotalSegmentator output does not match native image geometry")
    data = np.asanyarray(segmentation.dataobj)
    if not np.isfinite(data).all() or not np.equal(data, np.floor(data)).all():
        raise ValueError("TotalSegmentator output must contain finite integer labels")
    if not set(np.unique(data)).issubset({0} | set(label_map)):
        raise ValueError("TotalSegmentator output contains unknown v1 labels")
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    header = source.header.copy()
    header.set_data_dtype(np.uint8)
    primary = output / "total_v1.nii.gz"
    nib.save(nib.Nifti1Image(data.astype(np.uint8), source.affine, header), str(primary))
    names = set(label_map.values()) if roi_subset is None else set(roi_subset)
    if not names or not names.issubset(set(label_map.values())):
        raise ValueError("Unknown or empty TotalSegmentator v1 ROI subset")
    masks = []
    for label, name in sorted(label_map.items()):
        if name not in names:
            continue
        path = output / (name + ".nii.gz")
        nib.save(nib.Nifti1Image((data == label).astype(np.uint8), source.affine, header), str(path))
        masks.append(str(path))
    return str(primary), masks


def run_image(image, output, options, provider=None):
    """Run the frozen upstream preprocessing/inference, without changing its math."""
    from totalsegmentator.map_to_binary import class_map
    if provider is None:
        from totalsegmentator.python_api import totalsegmentator as provider
    subset = options.get("roi_subset")
    if subset is not None and (not subset or not set(subset).issubset(class_map["total"].values())):
        raise ValueError("Unknown TotalSegmentator v1 ROI subset")
    # Upstream ml=False writes per-organ masks. Save its returned native combined
    # mask too, making label-specific analysis possible without any second run.
    result = provider(str(image), str(output), task="total", fast=False, ml=False,
                      roi_subset=subset, nr_thr_resamp=options["nr_thr_resamp"],
                      nr_thr_saving=options["nr_thr_saving"],
                      force_split=options["force_split"], body_seg=False,
                      statistics=False, radiomics=False, preview=False, quiet=True)
    return write_native_outputs(image, result, output, class_map["total"], subset)


def options_from_config():
    device = cfg("device", "auto")
    if device not in ("auto", "cpu", "gpu"):
        raise ValueError("device must be auto, cpu or gpu")
    subset = cfg("roi_subset", "")
    subset = subset.split(",") if isinstance(subset, str) else subset
    result = {"device": device, "roi_subset": [str(s).strip() for s in subset if str(s).strip()] or None,
              "force_split": cfg_bool("force_split", False)}
    for name in ("nr_thr_resamp", "nr_thr_saving"):
        result[name] = int(cfg(name, "1"))
        if not 1 <= result[name] <= 2147483647:
            raise ValueError("Thread count must be a positive R integer")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--task", default="total", choices=("total",))
    parser.add_argument("--image")
    parser.add_argument("--sample-id")
    args = parser.parse_args()
    options = options_from_config()
    if options["device"] == "cpu":
        os.environ["CUDA_VISIBLE_DEVICES"] = ""
    bundle = prepare_inference("totalsegmentator_v1", "total")
    import torch
    if options["device"] == "gpu" and not torch.cuda.is_available():
        raise RuntimeError("Requested GPU is unavailable")
    from totalsegmentator.python_api import totalsegmentator
    disable_provider_downloads(bundle)
    # nnU-Net v1 creates raw/cropped-data directories during import. Its v1
    # setup helper points these unused writable directories at the weights.
    # Keep that bookkeeping in a job-local directory; only RESULTS_FOLDER is
    # the verified read-only model tree. No preprocessing parameters change.
    Path(args.output).mkdir(parents=True, exist_ok=True)
    runtime = tempfile.TemporaryDirectory(prefix=".nnunet-v1-", dir=args.output)
    weights = os.environ["TOTALSEG_WEIGHTS_PATH"]

    def setup_local_nnunet():
        os.environ["RESULTS_FOLDER"] = weights
        os.environ["nnUNet_raw_data_base"] = runtime.name
        os.environ["nnUNet_preprocessed"] = runtime.name

    import totalsegmentator.config as provider_config
    import totalsegmentator.python_api as provider_api
    provider_config.setup_nnunet = setup_local_nnunet
    provider_api.setup_nnunet = setup_local_nnunet
    setup_local_nnunet()
    image = args.image or cfg("image")
    sid = args.sample_id or cfg("sample_id")
    if image:
        if not sid:
            raise ValueError("Single-image mode requires sample_id")
        validate_input_file(image, IMAGE_EXTS)
        images = [(image, sid)]
    else:
        images = mapped_sample_files(cfg("image_asset", "images"), "images",
                                     artifact_types=("image_root",), extensions=IMAGE_EXTS)
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    records, mapping, failed = {}, {}, 0
    for path, sample_id in images:
        try:
            target = output / sample_token(sample_id)
            primary, masks = run_image(path, target, options, totalsegmentator)
            records[sample_id] = {"sample_id": sample_id, "primary_mask": primary,
                                  "mask_files": masks, "mask_dir": str(target), "status": "done"}
            mapping[sample_id] = {"primary": primary, "files": [primary] + masks}
        except Exception:
            failed += 1
            print("ERROR: Admitted image v1 segmentation failed", file=sys.stderr)
    metadata = {"provider": "totalsegmentator_v1", "task": "total", "resolution_mm": 1.5,
                "model_parts": [251, 252, 253, 254, 255], "folds": [0], "options": options,
                "model_bundle_manifest_sha256": bundle["manifest_sha256"]}
    (output / "seg_manifest.json").write_text(json.dumps(dict(metadata, samples=records), indent=2))
    (output / "segmentation_summary.json").write_text(json.dumps(dict(metadata,
        n_total=len(images), n_done=len(records), n_failed=failed,
        versions=package_versions(["TotalSegmentator", "nnunet-customized", "torch", "numpy", "nibabel"])), indent=2))
    runtime.cleanup()
    if failed:
        return 1
    if not image:
        write_collection_output_manifest(str(output), "mask_root", mapping)
    return 0


if __name__ == "__main__":
    sys.exit(main())
