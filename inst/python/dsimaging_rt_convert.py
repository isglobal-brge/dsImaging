#!/usr/bin/env python3
"""Convert exactly associated RTSTRUCT or binary SEG into one mask per sample."""

import argparse
import os
import re
import sys

from dsimaging_utils import (
    cfg, cfg_list, mapped_sample_files, mapped_sample_groups, package_versions,
    sample_token, write_collection_output_manifest, write_json,
)
from dsimaging_dicom import read_object, read_series, seg_mask, series_image, validate_rtstruct, rtstruct_mask


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    os.makedirs(args.output, exist_ok=True)
    try:
        import numpy as np
        import SimpleITK as sitk
        structures = dict((sid, path) for path, sid in mapped_sample_files(
            cfg("rt_asset", cfg("rt_struct_asset", "rt_struct")), "rt_struct",
            extensions=(".dcm",)))
        series = mapped_sample_groups(cfg("dicom_asset", "dicom"), "dicom", (".dcm",))
        selected = cfg_list("rois", [])
        segment_values = cfg_list("segment_numbers", [])
        if any(not re.fullmatch(r"[1-9][0-9]{0,4}", value) or int(value) > 65535
               for value in segment_values):
            raise RuntimeError("SEG segment selection must use positive segment numbers")
        segment_numbers = [int(value) for value in segment_values]
        if (selected and segment_numbers or
                len(set(segment_numbers)) != len(segment_numbers)):
            raise RuntimeError("SEG segment selection is ambiguous")
        if len(set(selected)) != len(selected):
            raise RuntimeError("ROI selection contains duplicates")
        outputs = {}
        for paths, sid in series:
            paths, objects = read_series(paths, sid)
            rt = read_object(structures[sid], sid)
            reference = series_image(paths)
            if str(rt.Modality) == "SEG":
                image = sitk.GetImageFromArray(seg_mask(rt, objects, selected, segment_numbers))
            elif str(rt.Modality) == "RTSTRUCT" and not segment_numbers:
                names = validate_rtstruct(rt, objects)
                rois = selected or names
                if not set(rois).issubset(names):
                    raise RuntimeError("A selected RTSTRUCT ROI is unavailable")
                union = rtstruct_mask(rt, objects, reference, rois)
                if not np.any(union):
                    raise RuntimeError("RTSTRUCT rasterization produced an empty mask")
                image = sitk.GetImageFromArray(union)
            else:
                raise RuntimeError("The RT object or segment selector is unsupported")
            if image.GetSize() != reference.GetSize():
                raise RuntimeError("RT conversion geometry is invalid")
            image.CopyInformation(reference)
            output = os.path.join(args.output, sample_token(sid) + "_rt.nii.gz")
            sitk.WriteImage(image, output)
            outputs[sid] = {"primary": output, "files": [output]}
        write_collection_output_manifest(args.output, "mask_root", outputs)
        write_json(os.path.join(args.output, "rt_conversion_summary.json"), {
            "n_samples": len(outputs), "versions": package_versions(["pydicom", "SimpleITK", "opencv-python"]),
            "rasterization": "physical-to-index; rounded vertices; OpenCV even-odd polygon filling",
        })
    except Exception:
        print("ERROR: Exact RT association or conversion failed", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
