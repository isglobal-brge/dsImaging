#!/usr/bin/env python3
"""dsImaging feature extraction runner.

Resolves collection assets only from the server-created worker context.
"""

import argparse
import hashlib
import re
import json
import os
import sys

from dsimaging_utils import cfg
from dsimaging_utils import (
    IMAGE_EXTS,
    MASK_EXTS,
    mapped_sample_files,
    package_versions,
    validate_input_file,
)


def _find_mask_from_manifest(input_dir, sample_id):
    """Read seg_manifest.json and return primary_mask for the sample.

    This is the canonical path for production. The manifest is written
    by the segmentation step and provides an explicit, unambiguous
    mapping from sample_id to mask file(s).
    """
    manifest_path = os.path.join(input_dir, "seg_manifest.json")
    if not os.path.exists(manifest_path):
        return None
    try:
        with open(manifest_path) as f:
            manifest = json.load(f)
        sample_entry = manifest.get("samples", {}).get(sample_id)
        if sample_entry and sample_entry.get("primary_mask"):
            root = os.path.realpath(input_dir)
            mask = sample_entry["primary_mask"]
            if not os.path.isabs(mask):
                mask = os.path.join(root, mask)
            mask = os.path.realpath(mask)
            if os.path.commonpath([root, mask]) == root and os.path.isfile(mask):
                return mask
    except Exception:
        print("  Warning: segmentation manifest could not be read", file=sys.stderr)
    return None


def load_effective_profile(settings_path, expected_sha256):
    """Verify the submitted immutable bytes before PyRadiomics schema validation."""
    if not settings_path or not re.fullmatch(r"[0-9a-f]{64}", expected_sha256 or ""):
        raise ValueError("An immutable effective profile and its checksum are required")
    with open(settings_path, "rb") as handle:
        payload = handle.read(1024 * 1024 + 1)
    if len(payload) > 1024 * 1024:
        raise ValueError("Effective radiomics profile exceeds its size limit")
    if hashlib.sha256(payload).hexdigest() != expected_sha256:
        raise ValueError("Effective radiomics profile checksum mismatch")
    document = json.loads(payload)
    keys = {"schema_version", "pyradiomics", "selected_features"}
    voxel = document.get("schema_version") == 2
    if voxel:
        keys.update(("voxel_based", "map_geometry"))
        if document.get("voxel_based") is not True or document.get("map_geometry") != "source_nearest":
            raise ValueError("Invalid voxel map contract")
    if not isinstance(document, dict) or set(document) != keys or document["schema_version"] not in (1, 2):
        raise ValueError("Unsupported effective radiomics profile schema")
    parameters = document["pyradiomics"]
    sections = {"setting", "imageType", "featureClass"}
    if voxel:
        sections.add("voxelSetting")
    if not isinstance(parameters, dict) or set(parameters) != sections:
        raise ValueError("Unsupported PyRadiomics configuration")
    if any(key in parameters["setting"] for key in ("voxelBased", "kernelRadius")):
        raise ValueError("Voxel controls belong in voxelSetting")
    if voxel:
        from dsimaging_voxel import validate_options
        validate_options(parameters)
        if parameters["voxelSetting"]["initValue"] == "nan":
            parameters["voxelSetting"]["initValue"] = float("nan")
    selected = document["selected_features"]
    if not isinstance(selected, list) or not all(isinstance(x, str) for x in selected):
        raise ValueError("Invalid selected feature specification")
    from radiomics import featureextractor
    # This constructor uses the package's official pykwalify parameter schema.
    extractor = featureextractor.RadiomicsFeatureExtractor(parameters)
    extractor.dsimaging_voxel_based = voxel
    extractor.dsimaging_parameters = parameters
    return extractor, selected


def _filter_selected_features(features, selected_features, sample_id):
    if not selected_features:
        return features
    missing = [name for name in selected_features if name not in features]
    if missing:
        raise ValueError(f"Selected feature(s) missing: {', '.join(missing)}")
    return {name: features[name] for name in selected_features}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--settings", default=None)
    parser.add_argument("--image", default=None,
                        help="Single image path (single-image mode)")
    parser.add_argument("--mask", default=None,
                        help="Single mask path (single-image mode)")
    parser.add_argument("--sample-id", default=None,
                        help="Sample identifier (single-image mode)")
    args = parser.parse_args()

    # Read the installed request context (legacy standalone CLI remains supported).
    image = args.image or cfg("image")
    mask = args.mask or cfg("mask")
    sample_id = getattr(args, "sample_id", None) or cfg("sample_id")

    print("dsImaging extraction")

    # Single-image mode
    if image:
        if not sample_id:
            print("ERROR: Single-image mode requires sample_id", file=sys.stderr)
            sys.exit(1)
        sid = sample_id
        if not mask:
            mask = _find_mask_from_manifest(args.input, sid)
        if not mask:
            print("ERROR: No mask found for the admitted image", file=sys.stderr)
            sys.exit(1)
        try:
            validate_input_file(image, IMAGE_EXTS)
            validate_input_file(mask, MASK_EXTS)
        except RuntimeError:
            print("ERROR: Admitted imaging inputs are unavailable", file=sys.stderr)
            sys.exit(1)
        pairs = [(image, mask, sid)]
        print("  Single-image mode")
    else:
        image_asset = cfg("image_asset", "images")
        mask_asset = cfg("mask_asset", "masks")
        try:
            images = mapped_sample_files(
                image_asset, "images", artifact_types=("image_root",),
                extensions=IMAGE_EXTS,
            )
            masks = dict((sid, path) for path, sid in mapped_sample_files(
                mask_asset, "masks", artifact_types=("mask_root",),
                extensions=MASK_EXTS,
            ))
        except RuntimeError:
            print("ERROR: Admitted imaging inputs are unavailable", file=sys.stderr)
            sys.exit(1)
        pairs = [(path, masks[sid], sid) for path, sid in images]

    print(f"  Found {len(pairs)} image-mask pairs")
    if not pairs:
        print("ERROR: No image-mask pairs found", file=sys.stderr)
        sys.exit(1)

    import pandas as pd

    settings_sha256 = cfg("settings_sha256", "")
    try:
        extractor, selected_features = load_effective_profile(
            args.settings, settings_sha256)
    except Exception:
        print("ERROR: Effective radiomics profile is unavailable or invalid", file=sys.stderr)
        sys.exit(1)
    if selected_features:
        print(f"  Selected features: {', '.join(selected_features)}")
    if extractor.dsimaging_voxel_based:
        from dsimaging_voxel import extract_maps
        extract_maps(pairs, extractor, selected_features, args.output, settings_sha256,
                     cfg("voxel_limits"))
        return

    results = []
    failures = 0
    for img, mask, sid in pairs:
        try:
            print("  Extracting admitted image")
            result = extractor.execute(img, mask)
            features = {}
            for k, v in result.items():
                if k.startswith("diagnostics"):
                    continue
                try:
                    features[k] = float(v)
                except (TypeError, ValueError):
                    features[k] = str(v)
            features = _filter_selected_features(features, selected_features, sid)
            features["sample_id"] = sid
            results.append(features)
        except Exception:
            print("  FAILED: admitted image extraction failed", file=sys.stderr)
            failures += 1

    if failures or len(results) != len(pairs):
        print("ERROR: Feature extraction did not complete the admitted roster",
              file=sys.stderr)
        sys.exit(1)

    df = pd.DataFrame(results)
    os.makedirs(args.output, exist_ok=True)
    df.to_parquet(os.path.join(args.output, "radiomics.parquet"), index=False)

    summary = {"n_samples": len(results), "n_features": len(df.columns)-1,
               "format": "parquet", "columns": list(df.columns),
               "effective_settings_hash": settings_sha256,
               "versions": package_versions([
                   "radiomics", "SimpleITK", "numpy", "pandas", "pyarrow"
               ])}
    with open(os.path.join(args.output, "extraction_summary.json"), "w") as f:
        json.dump(summary, f, indent=2)

    print(f"  Saved: {summary['n_samples']} samples x {summary['n_features']} features (parquet)")


if __name__ == "__main__":
    main()
