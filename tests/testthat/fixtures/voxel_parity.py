"""Numerical/geometry parity against independent direct PyRadiomics calls."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

import numpy as np
import SimpleITK as sitk
from radiomics import featureextractor, imageoperations


def reference_parameters(name):
    settings = {"binWidth": 25, "normalize": False, "label": 1}
    voxel = {"kernelRadius": 2, "maskedKernel": True, "initValue": 0, "voxelBatch": 256}
    types = {"Original": {}}
    classes = {"firstorder": ["Mean", "Entropy"]}
    if name == "radius": voxel["kernelRadius"] = 1
    if name == "unmasked": voxel["maskedKernel"] = False
    if name == "batch": voxel["voxelBatch"] = 7
    if name == "nan": voxel["initValue"] = float("nan")
    if name == "width": settings["binWidth"] = 70
    if name == "count": settings = {"binCount": 5, "normalize": False, "label": 1}
    if name == "normalize": settings.update(normalize=True, normalizeScale=100)
    if name == "resample": settings.update(resampledPixelSpacing=[1, 1, 1], interpolator="sitkLinear")
    if name == "filters": types = {"Original": {}, "LoG": {"sigma": [1]}, "Wavelet": {"wavelet": "haar"}}
    if name == "arithmetic": types = {key: {} for key in ("Original", "Square", "SquareRoot", "Logarithm", "Exponential", "Gradient")}
    if name == "resegment": settings["resegmentRange"] = [-50, 100]
    if name == "filter_label": types = {"Original": {"label": 2}, "Square": {}}
    if name == "textures":
        classes = {"glcm": ["Contrast"], "glrlm": ["RunEntropy"], "glszm": ["ZoneEntropy"],
                   "gldm": ["DependenceEntropy"], "ngtdm": ["Coarseness"]}
        settings.update(force2D=True, force2Ddimension=0, distances=[1])
    return {"setting": settings, "voxelSetting": voxel, "imageType": types, "featureClass": classes}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cases", required=True)
    parser.add_argument("--python-dir", required=True)
    parser.add_argument("--evidence")
    parser.add_argument("--public-dir")
    parser.add_argument("--run", nargs=5)
    args = parser.parse_args()
    sys.path.insert(0, args.python_dir)
    from dsimaging_voxel import geometry, nifti_values, validate_maps
    if args.run:
        from dsimaging_extract import main as extract
        from dsimaging_utils import install_request
        profile, image, mask, output, limits = args.run
        config = {"settings_sha256": hashlib.sha256(Path(profile).read_bytes()).hexdigest(),
                  "voxel_limits": json.loads(limits)}
        install_request(config, {}, str(Path(image).parent))
        sys.argv = ["extract", "--input", str(Path(image).parent), "--output", output,
                    "--settings", profile, "--image", image, "--mask", mask, "--sample-id", "case"]
        extract()
        import resource
        print(json.dumps({"peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}))
        return
    cases = json.loads(Path(args.cases).read_text())
    from dsimaging_extract import load_effective_profile
    try: load_effective_profile(cases[0]["path"], "0" * 64)
    except ValueError: pass
    else: raise AssertionError("Tampered settings checksum accepted")
    evidence = {"tolerance": {"rtol": 1e-10, "atol": 1e-10}, "cases": {}}
    observed = {}
    limits = dict(kernel_radius=10, voxel_batch=4096, input_voxels=512*1024**2,
                  output_bytes=8*1024**3, memory_mb=6144, timeout_secs=300)
    with tempfile.TemporaryDirectory(prefix="voxel-parity-") as temporary:
        root = Path(temporary)
        z, y, x = np.indices((12, 13, 14))
        values = (13*z + 7*y + 19*x + 70*((x//2) % 2) - 300).astype(np.float32)
        labels = ((x-6)**2 + (y-6)**2 + (z-5)**2 < 20).astype(np.uint8)
        source = sitk.GetImageFromArray(values)
        source.SetSpacing((1.3, 1.8, 2.1)); source.SetOrigin((10.4, -15.2, 4.1))
        source.SetDirection((0, -1, 0, 1, 0, 0, 0, 0, 1))
        mask = sitk.GetImageFromArray(labels); mask.CopyInformation(source)
        image_path, mask_path = root / "image.nii.gz", root / "mask.nii.gz"
        sitk.WriteImage(source, str(image_path)); sitk.WriteImage(mask, str(mask_path))
        for case in cases:
            name, path = case["name"], case["path"]
            public = name == "public"
            if public and not args.public_dir: continue
            img = Path(args.public_dir) / "lung1_image.nrrd" if public else image_path
            msk = Path(args.public_dir) / "lung1_label.nrrd" if public else mask_path
            if name == "filter_label":
                special = labels.copy(); special[4:7, 5:8, 5:8] = 2
                special_mask = sitk.GetImageFromArray(special); special_mask.CopyInformation(source)
                msk = root / "two-labels.nii.gz"; sitk.WriteImage(special_mask, str(msk))
            output = root / name
            command = [sys.executable, __file__, "--cases", args.cases, "--python-dir", args.python_dir,
                       "--run", path, str(img), str(msk), str(output), json.dumps(limits)]
            started = time.monotonic()
            result = subprocess.run(command, capture_output=True, text=True, timeout=330)
            assert result.returncode == 0, (name, result.stdout, result.stderr)
            runtime = json.loads(result.stdout.splitlines()[-1])
            runtime["elapsed_seconds"] = time.monotonic() - started
            p = reference_parameters(name)
            reference_extractor = featureextractor.RadiomicsFeatureExtractor(p)
            reference = reference_extractor.execute(str(img), str(msk), voxelBased=True)
            preprocessed_image, preprocessed_mask = reference_extractor.loadImage(str(img), str(msk), **dict(reference_extractor.settings, voxelBased=True))
            _, corrected = imageoperations.checkMask(preprocessed_image, preprocessed_mask, **reference_extractor.settings)
            if corrected is not None: preprocessed_mask = corrected
            if p["setting"].get("resegmentRange") is not None:
                preprocessed_mask = imageoperations.resegmentMask(preprocessed_image, preprocessed_mask, **reference_extractor.settings)
            doc = json.loads((output / "dsimaging_output_manifest.json").read_text())
            assert len(doc["samples"]) == 1
            sample = doc["samples"][0]
            actual_source = sitk.ReadImage(str(img))
            support = sitk.GetArrayFromImage(sitk.ReadImage(str(output / sample["support"]))) > 0
            expected_names = {k for k in reference if not k.startswith("diagnostics_")}
            assert set(sample["maps"]) == expected_names, (name, set(sample["maps"]), expected_names)
            error, tested = 0.0, 0
            for name_key, item in sample["maps"].items():
                support = sitk.GetArrayFromImage(sitk.ReadImage(str(output / item["support"]))) > 0
                label = 2 if name == "filter_label" and name_key.startswith("original_") else 1
                expected_support = sitk.Resample(sitk.Cast(preprocessed_mask == label, sitk.sitkUInt8),
                    reference[name_key], sitk.Transform(), sitk.sitkNearestNeighbor, 0, sitk.sitkUInt8)
                expected_support = sitk.Resample(expected_support, actual_source, sitk.Transform(),
                    sitk.sitkNearestNeighbor, 0, sitk.sitkUInt8)
                np.testing.assert_array_equal(support, sitk.GetArrayFromImage(expected_support) > 0)
                actual_img = sitk.ReadImage(str(output / item["file"]))
                actual = nifti_values(output / item["file"])
                for field in geometry(actual_source):
                    np.testing.assert_allclose(geometry(actual_img)[field], geometry(actual_source)[field], rtol=1e-6, atol=1e-5)
                expected_image = sitk.Resample(reference[name_key], actual_source, sitk.Transform(),
                    sitk.sitkNearestNeighbor, p["voxelSetting"]["initValue"], sitk.sitkFloat64)
                expected = sitk.GetArrayFromImage(expected_image)
                expected[~support] = p["voxelSetting"]["initValue"]
                np.testing.assert_allclose(actual, expected, rtol=1e-10, atol=1e-10, equal_nan=True)
                error = max(error, float(np.max(np.abs(actual[support] - expected[support]))))
                tested += actual.size
                if name_key in ("original_firstorder_Mean", "original_firstorder_Entropy") and not public:
                    observed[(name, name_key)] = actual[support]
            validate_maps(output)
            runtime.update(features=len(sample["maps"]), values=tested, roi_voxels=int(support.sum()),
                           source_voxels=int(support.size), max_absolute_error=error,
                           source_sha256=sample["source_sha256"], mask_sha256=sample["mask_sha256"])
            evidence["cases"][name] = runtime
            # Geometry/ROI edits must fail independently of the transport digest.
            if name == "base":
                first = next(iter(sample["maps"].values()))
                first["roi"]["mean"] += 100
                (output / "dsimaging_output_manifest.json").write_text(json.dumps(doc))
                try: validate_maps(output)
                except ValueError: pass
                else: raise AssertionError("Tampered ROI measurement accepted")
                first["roi"]["mean"] -= 100
                (output / "dsimaging_output_manifest.json").write_text(json.dumps(doc))
                tampered = sitk.ReadImage(str(output / first["file"]))
                tampered.SetOrigin(tuple(v + 5 for v in tampered.GetOrigin()))
                sitk.WriteImage(tampered, str(output / first["file"]))
                try: validate_maps(output)
                except ValueError: pass
                else: raise AssertionError("Tampered map geometry accepted")
                bad_limits = dict(limits, output_bytes=1)
                command[-2:] = [str(root / "over-budget"), json.dumps(bad_limits)]
                failed = subprocess.run(command, capture_output=True, text=True, timeout=30)
                assert failed.returncode != 0
                assert not (root / "over-budget" / "dsimaging_output_manifest.json").exists()
        for name, feature in [("radius", "Mean"), ("unmasked", "Mean"), ("width", "Entropy"),
                              ("count", "Entropy"), ("normalize", "Mean")]:
            key = "original_firstorder_" + feature
            assert not np.allclose(observed[("base", key)], observed[(name, key)])
        for feature in ("Mean", "Entropy"):
            key = "original_firstorder_" + feature
            np.testing.assert_allclose(observed[("base", key)], observed[("batch", key)], rtol=1e-12, atol=1e-12)
    evidence["pass"] = True
    if args.evidence: Path(args.evidence).write_text(json.dumps(evidence, indent=2))
    print(json.dumps(evidence))


if __name__ == "__main__": main()
