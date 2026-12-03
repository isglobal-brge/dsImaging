#!/usr/bin/env python3
"""Disclosure-local image and mask QC metrics for dsImaging jobs."""

import argparse
import csv
import os
import sys

from dsimaging_utils import (
    IMAGE_EXTS,
    MASK_EXTS,
    cfg,
    mapped_sample_files,
    package_versions,
    write_json,
)


def image_metrics(path):
    import SimpleITK as sitk
    import numpy as np

    img = sitk.ReadImage(path)
    arr = sitk.GetArrayFromImage(img).astype("float64")
    return {
        "size": "x".join(str(v) for v in img.GetSize()),
        "spacing": "x".join(f"{v:.6g}" for v in img.GetSpacing()),
        "slice_count": int(img.GetSize()[-1]),
        "voxel_size_mm3": float(np.prod(img.GetSpacing())),
        "image_min": float(np.min(arr)),
        "image_max": float(np.max(arr)),
        "image_mean": float(np.mean(arr)),
        "image_std": float(np.std(arr)),
    }, img, arr


def mask_metrics(mask_path, image, image_arr):
    import SimpleITK as sitk
    import numpy as np

    mask = sitk.ReadImage(mask_path)
    if mask.GetSize() != image.GetSize() or mask.GetSpacing() != image.GetSpacing():
        mask = sitk.Resample(mask, image, sitk.Transform(), sitk.sitkNearestNeighbor, 0, sitk.sitkUInt8)
    marr = sitk.GetArrayFromImage(mask) > 0
    voxels = int(np.sum(marr))
    spacing = image.GetSpacing()
    voxel_volume = float(np.prod(spacing))
    out = {
        "mask_voxels": voxels,
        "mask_volume": voxels * voxel_volume,
    }
    if voxels > 0:
        vals = image_arr[marr]
        out.update({
            "masked_mean": float(np.mean(vals)),
            "masked_std": float(np.std(vals)),
            "masked_min": float(np.min(vals)),
            "masked_max": float(np.max(vals)),
        })
    return out


def segmentation_metrics(mask_path, reference_path):
    """Binary foreground Dice and symmetric surface HD95 in millimetres.

    Masks must share a physical grid; mismatches fail instead of silently
    resampling. Both empty: Dice=1, HD95=0. One empty: Dice=0, HD95 missing.
    """
    import SimpleITK as sitk
    import numpy as np

    predicted = sitk.ReadImage(mask_path)
    reference = sitk.ReadImage(reference_path)
    if (predicted.GetSize() != reference.GetSize() or
        not np.allclose(predicted.GetSpacing(), reference.GetSpacing()) or
        not np.allclose(predicted.GetOrigin(), reference.GetOrigin()) or
        not np.allclose(predicted.GetDirection(), reference.GetDirection())):
        raise ValueError("Segmentation grids differ")
    a = sitk.GetArrayFromImage(predicted) > 0
    b = sitk.GetArrayFromImage(reference) > 0
    total = int(a.sum()) + int(b.sum())
    dice = 2.0 * int((a & b).sum()) / total if total else 1.0
    if not a.any() or not b.any():
        hd95 = 0.0 if not total else float("nan")
    else:
        def surface(mask):
            padded = np.pad(mask, 1, constant_values=False)
            inner = mask.copy()
            for axis in range(mask.ndim):
                for shift in (-1, 1):
                    slices = [slice(1, -1)] * mask.ndim
                    slices[axis] = slice(1 + shift, padded.shape[axis] - 1 + shift)
                    inner &= padded[tuple(slices)]
            return mask & ~inner

        def distances_to(boundary):
            image = sitk.GetImageFromArray(boundary.astype(np.uint8))
            image.CopyInformation(predicted)
            distances = sitk.SignedMaurerDistanceMap(image, insideIsPositive=False,
                squaredDistance=False, useImageSpacing=True)
            return np.abs(sitk.GetArrayFromImage(distances))

        surface_a, surface_b = surface(a), surface(b)
        ab = distances_to(surface_b)[surface_a]
        ba = distances_to(surface_a)[surface_b]
        hd95 = float(np.quantile(np.concatenate([ab, ba]), 0.95))
    return {"dice": dice, "hd95_mm": hd95}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    image_asset = cfg("image_asset", "images")
    mask_asset = cfg("mask_asset", "")
    reference_asset = cfg("reference_mask_asset", "")
    try:
        images = dict((sid, path) for path, sid in mapped_sample_files(
            image_asset, "images", artifact_types=("image_root",),
            extensions=IMAGE_EXTS,
        ))
        masks = dict((sid, path) for path, sid in mapped_sample_files(
            mask_asset, "masks", artifact_types=("mask_root",),
            extensions=MASK_EXTS,
        )) if mask_asset else {}
        references = dict((sid, path) for path, sid in mapped_sample_files(
            reference_asset, "reference_masks", artifact_types=("mask_root",),
            extensions=MASK_EXTS,
        )) if reference_asset else {}
        if reference_asset and (set(references) != set(images) or set(masks) != set(images)):
            raise RuntimeError("Complete paired masks are required")
    except RuntimeError:
        print("ERROR: Admitted imaging inputs are unavailable", file=sys.stderr)
        sys.exit(1)
    if not images:
        print("ERROR: No images found", file=sys.stderr)
        sys.exit(1)
    os.makedirs(args.output, exist_ok=True)

    rows = []
    for sid, image_path in sorted(images.items()):
        row, img, arr = image_metrics(image_path)
        row["sample_id"] = sid
        if sid in masks:
            row.update(mask_metrics(masks[sid], img, arr))
        if reference_asset:
            row.update(segmentation_metrics(masks[sid], references[sid]))
        rows.append(row)

    all_fields = []
    for row in rows:
        for key in row.keys():
            if key not in all_fields:
                all_fields.append(key)
    csv_path = os.path.join(args.output, "imaging_qc_metrics.csv")
    with open(csv_path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=all_fields)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)

    write_json(os.path.join(args.output, "imaging_qc_summary.json"), {
        "n_samples": len(rows),
        "has_masks": bool(masks),
        "table": csv_path,
        "versions": package_versions(["SimpleITK", "numpy"]),
    })


if __name__ == "__main__":
    main()
