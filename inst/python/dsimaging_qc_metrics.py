#!/usr/bin/env python3
"""Disclosure-local image and mask QC metrics for dsImaging jobs."""

import argparse
import csv
import json
import os
import re
import sys

from dsimaging_utils import (
    IMAGE_EXTS,
    MASK_EXTS,
    cfg,
    mapped_sample_groups,
    mapped_sample_files,
    package_versions,
    write_json,
)


def image_metrics(path, sample_id=None):
    import SimpleITK as sitk
    import numpy as np

    if isinstance(path, (list, tuple)):
        if len(path) == 1:
            path = path[0]
        else:
            from dsimaging_dicom import read_series, series_image
            ordered, _ = read_series(path, sample_id)
            img = series_image(ordered)
    if isinstance(path, str):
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


def segmentation_metrics(mask_path, reference_path, label_map=None,
                         absent_reference="missing", hd95="pooled",
                         aggregate="available"):
    """Private native-grid Dice and surface HD95, optionally by named labels.

    Masks must share a physical grid; mismatches fail instead of silently
    resampling. Both empty: Dice=1, HD95=0. One empty: Dice=0, HD95 missing.
    With a label map, an absent reference defaults to missing, not perfect
    agreement. ``dice`` then averages organ Dice within this patient. Pooled
    HD95 uses concatenated directed distances; max_directed takes the maximum
    of the two directed 95th percentiles. Boundaries are face-connected.
    """
    import SimpleITK as sitk
    import numpy as np

    predicted = sitk.ReadImage(mask_path)
    reference = sitk.ReadImage(reference_path)
    if (predicted.GetSize() != reference.GetSize() or
        not np.allclose(predicted.GetSpacing(), reference.GetSpacing(), rtol=0, atol=1e-5) or
        not np.allclose(predicted.GetOrigin(), reference.GetOrigin(), rtol=0, atol=1e-5) or
        not np.allclose(predicted.GetDirection(), reference.GetDirection(), rtol=0, atol=1e-5)):
        raise ValueError("Segmentation grids differ")
    if hd95 not in ("pooled", "max_directed"):
        raise ValueError("Unknown HD95 convention")
    if absent_reference not in ("missing", "empty", "error"):
        raise ValueError("Unknown absent-reference rule")
    if aggregate not in ("available", "complete"):
        raise ValueError("Unknown organ averaging rule")
    a = sitk.GetArrayFromImage(predicted)
    b = sitk.GetArrayFromImage(reference)
    if label_map is None:
        return _binary_metrics(a > 0, b > 0, predicted, hd95)
    if isinstance(label_map, str):
        label_map = json.loads(label_map)
    if not isinstance(label_map, dict) or not label_map:
        raise ValueError("label_map must be a nonempty named mapping")
    out, scores = {}, []
    for name, mapping in label_map.items():
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", name):
            raise ValueError("Invalid organ column name")
        if (not isinstance(mapping, dict) or len(mapping) != 2 or
                len(set(mapping) & {"prediction", "prediction_bit"}) != 1 or
                len(set(mapping) & {"reference", "reference_bit"}) != 1):
            raise ValueError("Each organ needs one prediction and one reference selector")
        def values(key):
            value = np.atleast_1d(mapping[key])
            if (value.ndim != 1 or not value.size or not np.issubdtype(value.dtype, np.number)
                    or not np.isfinite(value).all() or not (value == np.floor(value)).all()):
                raise ValueError("Label values must be finite integers")
            return value
        def select(array, side):
            if side in mapping:
                return np.isin(array, values(side))
            bit = values(side + "_bit")
            if bit.size != 1 or bit[0] <= 0 or bit[0] > np.iinfo(np.int32).max:
                raise ValueError("Bit selectors must be positive signed-32-bit integers")
            if (not np.isfinite(array).all() or not (array == np.floor(array)).all()
                    or (array < 0).any() or (array >= 2**63).any()):
                raise ValueError("Bit-encoded masks must contain nonnegative signed-64-bit integer values")
            return np.bitwise_and(array.astype(np.int64), int(bit[0])) != 0
        pa, rb = select(a, "prediction"), select(b, "reference")
        present = bool(rb.any())
        if not present and absent_reference == "error":
            raise ValueError("Requested reference label is absent")
        result = (_binary_metrics(pa, rb, predicted, hd95)
                  if present or absent_reference == "empty"
                  else {"dice": float("nan"), "hd95_mm": float("nan")})
        out["reference_present_" + name] = int(present)
        out.update({key + "_" + name: value for key, value in result.items()})
        scores.append(result)
    for metric in ("dice", "hd95_mm"):
        vals = np.array([s[metric] for s in scores])
        out[metric] = (float(np.mean(vals)) if aggregate == "complete" else
                       float(np.mean(vals[np.isfinite(vals)])) if np.isfinite(vals).any()
                       else float("nan"))
    out["n_reference_organs"] = sum(out["reference_present_" + name] for name in label_map)
    return out


def _binary_metrics(a, b, predicted, convention):
    import SimpleITK as sitk
    import numpy as np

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
            # A fully occupied boundary (e.g. a 1- or 2-voxel-wide image) has
            # no background. Maurer needs explicit background to avoid its
            # sentinel distances; padding preserves every physical spacing.
            image = sitk.ConstantPad(image, [1] * image.GetDimension(),
                                     [1] * image.GetDimension(), 0)
            distances = sitk.SignedMaurerDistanceMap(image, insideIsPositive=False,
                squaredDistance=False, useImageSpacing=True)
            cropped = sitk.GetArrayFromImage(distances)[(slice(1, -1),) * boundary.ndim]
            return np.abs(cropped)

        surface_a, surface_b = surface(a), surface(b)
        ab = distances_to(surface_b)[surface_a]
        ba = distances_to(surface_a)[surface_b]
        hd95 = (float(np.quantile(np.concatenate([ab, ba]), 0.95))
                if convention == "pooled" else
                float(max(np.quantile(ab, 0.95), np.quantile(ba, 0.95))))
    return {"dice": dice, "hd95_mm": hd95}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    image_asset = cfg("image_asset", "images")
    mask_asset = cfg("mask_asset", "")
    reference_asset = cfg("reference_mask_asset", "")
    label_map = cfg("label_map")
    absent_reference = cfg("absent_reference", "missing")
    hd95 = cfg("hd95", "pooled")
    aggregate = cfg("aggregate", "available")
    try:
        images = dict((sid, paths) for paths, sid in mapped_sample_groups(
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
        row, img, arr = image_metrics(image_path, sid)
        row["sample_id"] = sid
        if sid in masks:
            row.update(mask_metrics(masks[sid], img, arr))
        if reference_asset:
            row.update(segmentation_metrics(masks[sid], references[sid],
                label_map, absent_reference, hd95, aggregate))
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
        "label_map": json.loads(label_map) if isinstance(label_map, str) else label_map,
        "absent_reference": absent_reference, "hd95": hd95, "aggregate": aggregate,
        "table": csv_path,
        "versions": package_versions(["SimpleITK", "numpy"]),
    })


if __name__ == "__main__":
    main()
