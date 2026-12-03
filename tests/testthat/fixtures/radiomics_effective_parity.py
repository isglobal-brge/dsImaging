"""Independent numerical reference: do not read effective settings for controls."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import numpy as np
import pandas as pd
import SimpleITK as sitk
from radiomics import featureextractor


def independent_parameters(case):
    settings = {
        "binWidth": 25,
        "resampledPixelSpacing": None,
        "interpolator": "sitkBSpline",
        "normalize": False,
        "force2D": False,
        "label": 1,
        "geometryTolerance": 1e-6,
        "additionalInfo": False,
    }
    image_types = {"Original": {}}
    classes = {"firstorder": None, "glrlm": None}
    selection = []
    if case == "width50":
        settings["binWidth"] = 50
    elif case == "normalized":
        settings["normalize"] = True
    elif case == "resampled":
        settings["resampledPixelSpacing"] = [1, 1, 1]
    elif case == "force2d":
        settings["force2D"] = True
    elif case == "filtered":
        image_types = {"Original": {}, "Square": {}}
    elif case == "selected":
        selection = ["original_firstorder_Energy", "original_glrlm_GrayLevelNonUniformity"]
    elif case == "class_selection":
        classes = {"glcm": None}
    elif case != "width25":
        raise ValueError(case)
    return {"setting": settings, "imageType": image_types, "featureClass": classes}, selection


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-dir", required=True)
    parser.add_argument("--cases", required=True)
    args = parser.parse_args()
    cases = json.loads(Path(args.cases).read_text())
    evidence = {"cases": {}, "tolerance": {"rtol": 1e-12, "atol": 1e-12}}
    observed = {}
    with tempfile.TemporaryDirectory(prefix="dsimaging-parity-") as temporary:
        root = Path(temporary)
        z, y, x = np.indices((18, 19, 20))
        rng = np.random.default_rng(20261203)
        values = (13 * z + 4 * y + 9 * x + 120 * ((x // 3) % 2) +
                  rng.normal(0, 3, z.shape) - 300).astype(np.float32)
        mask = np.zeros(values.shape, dtype=np.uint8)
        mask[3:15, 3:16, 3:17] = 1
        image = sitk.GetImageFromArray(values)
        labels = sitk.GetImageFromArray(mask)
        image.SetSpacing((1.3, 1.8, 2.1))
        labels.CopyInformation(image)
        image_path, mask_path = root / "image.nii.gz", root / "mask.nii.gz"
        sitk.WriteImage(image, str(image_path))
        sitk.WriteImage(labels, str(mask_path))
        for case in cases:
            name = case["name"]
            output = root / name
            env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1",
                       DSHPC_CFG_SETTINGS_SHA256=case["sha256"],
                       PYTHONPATH=args.python_dir)
            result = subprocess.run([
                sys.executable, str(Path(args.python_dir) / "dsimaging_extract.py"),
                "--input", str(root), "--output", str(output),
                "--settings", case["path"], "--image", str(image_path),
                "--mask", str(mask_path), "--sample-id", "synthetic-case",
            ], env=env, capture_output=True, text=True, timeout=90)
            assert result.returncode == 0, (name, result.stdout, result.stderr)
            table = pd.read_parquet(output / "radiomics.parquet")
            actual = {key: float(table[key].iloc[0]) for key in table if key != "sample_id"}
            # The control configuration above is deliberately assembled without
            # consulting the runner's document, helpers, or YAML profile.
            parameters, selection = independent_parameters(name)
            reference = featureextractor.RadiomicsFeatureExtractor(parameters).execute(
                str(image_path), str(mask_path))
            expected = {key: float(value) for key, value in reference.items()
                        if not key.startswith("diagnostics") and (not selection or key in selection)}
            assert actual.keys() == expected.keys(), name
            errors = []
            for key in expected:
                np.testing.assert_allclose(actual[key], expected[key], rtol=1e-12, atol=1e-12,
                                           err_msg=f"{name}: {key}")
                errors.append(abs(actual[key] - expected[key]))
            summary = json.loads((output / "extraction_summary.json").read_text())
            assert summary["effective_settings_hash"] == case["sha256"]
            evidence["cases"][name] = {"features": len(actual), "max_absolute_error": max(errors)}
            observed[name] = actual
        entropy = "original_firstorder_Entropy"
        energy = "original_firstorder_Energy"
        glrlm = "original_glrlm_GrayLevelNonUniformity"
        assert observed["width25"][entropy] != observed["width50"][entropy]
        assert observed["width25"][energy] != observed["normalized"][energy]
        assert observed["width25"][energy] != observed["resampled"][energy]
        assert observed["width25"][glrlm] != observed["force2d"][glrlm]
        evidence["width_sensitivity"] = {
            "width25_entropy": observed["width25"][entropy],
            "width50_entropy": observed["width50"][entropy],
        }
        # Tampering must be rejected before the first extraction.
        sys.path.insert(0, args.python_dir)
        from dsimaging_extract import load_effective_profile
        original = Path(cases[0]["path"]).read_bytes()
        corrupt = root / "corrupt.json"
        corrupt.write_bytes(original + b" ")
        try:
            load_effective_profile(str(corrupt), cases[0]["sha256"])
        except ValueError as exc:
            assert "checksum mismatch" in str(exc)
        else:
            raise AssertionError("Tampered effective profile was accepted")
        evidence["tamper_rejected"] = True
    print(json.dumps(evidence, sort_keys=True))


if __name__ == "__main__":
    main()
