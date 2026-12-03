#!/usr/bin/env python3
"""Administrator-only, offline validation of a locked dsImaging capability.

No patient input, package installation, provider download or model inference is
performed here. Model recipes are verified separately before enablement.
"""
import argparse
import hashlib
import importlib.metadata
import json
import os
import platform
import re
import sys
import tempfile
from pathlib import Path


def digest_file(path):
    value = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def smoke(kind, torch_variant):
    if kind == "lungmask-nifti-v1":
        import torch
        import SimpleITK as sitk
        import numpy as np
        from lungmask.resunet import UNet
        if torch_variant == "cpu":
            assert torch.version.cuda is None, "CPU lock requires CPU-only Torch"
            device = "cpu"
        elif torch_variant == "cuda12.1":
            assert torch.version.cuda == "12.1" and torch.cuda.is_available(), "CUDA 12.1 device is unavailable"
            device = "cuda"
        else:
            raise ValueError("Unsupported LungMask Torch variant")
        network = UNet(n_classes=3, padding=True, depth=5, up_mode="upsample",
                       batch_norm=True, residual=False).to(device).eval()
        with torch.no_grad():
            output = network(torch.zeros((1, 1, 32, 32), device=device))
        assert tuple(output.shape) == (1, 3, 32, 32) and bool(torch.isfinite(output).all())
        return
    if kind == "totalseg-v1-nifti-v1":
        import torch
        import numpy as np
        import nibabel as nib
        import totalsegmentator.python_api
        import nnunet.inference.predict
        from dsimaging_seg_totalseg_v1 import write_native_outputs
        if torch_variant == "cpu":
            assert torch.version.cuda is None, "CPU lock requires CPU-only Torch"
        elif torch_variant == "cuda12.4":
            assert torch.version.cuda == "12.4" and torch.cuda.is_available(), "CUDA 12.4 device is unavailable"
        else:
            raise ValueError("Unsupported TotalSegmentator v1 Torch variant")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "image.nii.gz"
            affine = np.diag([0.75, 0.75, 3.0, 1.0])
            image = nib.Nifti1Image(np.zeros((8, 8, 8), dtype=np.int16), affine)
            nib.save(image, path)
            data = np.zeros((8, 8, 8), dtype=np.uint8)
            data[1:4, 1:4, 1:4] = 12
            primary, masks = write_native_outputs(path, nib.Nifti1Image(data, affine),
                Path(tmp) / "out", {12: "adrenal_gland_left"})
            assert np.array_equal(nib.load(primary).get_fdata(), data)
            assert int(nib.load(masks[0]).get_fdata().sum()) == 27
        return
    if kind == "foundation-synthetic-v1":
        from array import array
        from dsimaging_foundation import synthetic_network
        values = array("f", [0.6]) * (50 ** 3)
        if sys.byteorder != "little":
            values.byteswap()
        features, score = synthetic_network(values.tobytes())
        assert len(features) == 4096 and 0 < score < 1
        return
    if kind == "foundation-pai-v1":
        import torch
        import itk
        import monai
        import nibabel
        import SimpleITK
        from monai.networks.nets import resnet50
        from dsimaging_foundation import profile_sha256, RESEARCH
        assert torch.version.cuda is None, "The prepared foundation CPU lock requires CPU Torch"
        assert len(profile_sha256(RESEARCH)) == 64
        # Architecture and preprocessing imports are checked without allocating
        # the 738MB encoder or claiming a real-weight numerical parity result.
        return
    import numpy as np
    import SimpleITK as sitk
    import pandas as pd
    import pyarrow  # noqa: F401; import compatibility is part of the contract
    import boto3
    import pydicom  # noqa: F401
    import yaml  # noqa: F401
    # Exercise S3 serialization without contacting a source store or credentials.
    from botocore.config import Config
    from botocore import UNSIGNED
    client = boto3.client("s3", region_name="us-east-1", aws_access_key_id="fixture",
                          aws_secret_access_key="fixture", config=Config(signature_version=UNSIGNED))
    client.generate_presigned_url("get_object", Params={"Bucket": "fixture", "Key": "image.nii.gz"})
    array = np.arange(6 * 6 * 6, dtype=np.float32).reshape(6, 6, 6)
    image = sitk.GetImageFromArray(array)
    mask_array = np.zeros_like(array, dtype=np.uint8)
    mask_array[1:5, 1:5, 1:5] = 1
    mask = sitk.GetImageFromArray(mask_array)
    with tempfile.TemporaryDirectory(prefix="dsimaging-doctor-") as temporary:
        path = os.path.join(temporary, "image.nii.gz")
        sitk.WriteImage(image, path)
        assert np.array_equal(sitk.GetArrayFromImage(sitk.ReadImage(path)), array)
        output = {"sample_id": ["synthetic"], "value": [1.0]}
        if kind == "radiomics-parquet-voxel-v2":
            from radiomics import featureextractor
            extractor = featureextractor.RadiomicsFeatureExtractor({
                "setting": {"binWidth": 25.0}, "imageType": {"Original": {}},
                "featureClass": {"firstorder": ["Mean", "Energy"]}})
            result = extractor.execute(image, mask)
            assert abs(float(result["original_firstorder_Mean"]) - float(array[mask_array == 1].mean())) < 1e-8
            output["value"] = [float(result["original_firstorder_Energy"])]
            from dsimaging_voxel import nifti_values
            voxel = featureextractor.RadiomicsFeatureExtractor({
                "setting": {"binWidth": 25}, "imageType": {"Original": {}},
                "featureClass": {"firstorder": ["Mean"]},
                "voxelSetting": {"kernelRadius": 1, "maskedKernel": True,
                                 "initValue": 0, "voxelBatch": 8}})
            maps = voxel.execute(image, mask, voxelBased=True)
            feature_map = maps["original_firstorder_Mean"]
            assert isinstance(feature_map, sitk.Image)
            assert abs(float(feature_map[2, 2, 2]) - float(array[1:4, 1:4, 1:4].mean())) < 1e-8
            map_path = os.path.join(temporary, "map.nii.gz")
            sitk.WriteImage(feature_map, map_path)
            assert np.isfinite(nifti_values(map_path)).all()
        elif kind == "threshold-nifti-v1":
            from dsimaging_seg_ct_threshold import segment_image
            air = np.zeros((12, 12, 12), dtype=np.float32)
            air[3:9, 3:9, 3:9] = -800
            segmented = segment_image(sitk.GetImageFromArray(air), -320, 2, 1)
            if isinstance(segmented, tuple):
                segmented = segmented[0]
            assert int(sitk.GetArrayFromImage(segmented).sum()) > 0
        elif kind == "monai-nifti-v1":
            import torch
            import monai
            import nibabel  # noqa: F401
            from monai.networks.nets import UNet
            if torch_variant == "cpu":
                assert torch.version.cuda is None, "CPU lock requires a CPU-only Torch wheel"
                device = "cpu"
            elif torch_variant == "cuda12.4":
                assert torch.version.cuda == "12.4" and torch.cuda.is_available(), "CUDA 12.4 device is unavailable"
                device = "cuda"
            else:
                raise ValueError("Unapproved Torch variant")
            network = UNet(spatial_dims=3, in_channels=1, out_channels=2,
                           channels=(4, 8), strides=(2,), num_res_units=0).to(device)
            with torch.no_grad():
                result = network(torch.zeros((1, 1, 8, 8, 8), device=device))
            assert tuple(result.shape) == (1, 2, 8, 8, 8)
            assert bool(torch.isfinite(result).all())
        else:
            raise ValueError("Unknown smoke test")
        table = os.path.join(temporary, "output.parquet")
        pd.DataFrame(output).to_parquet(table, index=False)
        assert pd.read_parquet(table).to_dict(orient="list") == output


def probe(request):
    if platform.python_implementation() != "CPython" or sys.version_info[:2] != (3, 11):
        raise ValueError("The lock supports CPython 3.11 only")
    if sys.platform != "linux" or platform.machine() != "x86_64":
        raise ValueError("The lock supports Linux x86_64 only")
    inventory = request["packages"]
    packages = {}
    markers = []
    files = []
    for expected in inventory:
        distribution = importlib.metadata.distribution(expected["name"])
        if distribution.version != expected["version"]:
            raise ValueError("Version mismatch for " + expected["name"])
        entries = []
        for relative in sorted(distribution.files or [], key=str):
            # Interpreter caches and generated entry-point scripts are not runtime libraries.
            if str(relative).endswith((".pyc", ".pyo")) or ".." in relative.parts:
                continue
            path = Path(distribution.locate_file(relative)).absolute()
            if not path.is_file():
                raise ValueError("Missing installed file for " + expected["name"])
            content_hash = digest_file(path)
            info = path.stat()
            files.append(dict(path=str(path), size=info.st_size, mtime=info.st_mtime))
            entries.append([str(relative), content_hash])
            if path.name in ("RECORD", "METADATA"):
                markers.append(dict(path=str(path), sha256=content_hash))
        if not entries:
            raise ValueError("Installed inventory missing for " + expected["name"])
        packages[expected["name"]] = dict(version=distribution.version,
            content_sha256=hashlib.sha256(json.dumps(entries, separators=(",", ":")).encode()).hexdigest())
    python = str(Path(sys.executable).absolute())
    if not files:
        info = Path(python).stat()
        files.append(dict(path=python, size=info.st_size, mtime=info.st_mtime))
    identity = dict(python_version=platform.python_version(), python_sha256=digest_file(python), packages=packages)
    result = dict(installed=True, validated=False, python=python, identity=identity,
                  markers=markers, files=files, validation_identity=request["smoke"])
    try:
        smoke(request["smoke"], request.get("torch_variant"))
    except Exception as exc:
        result.update(reason_code="smoke_failed", diagnostics=type(exc).__name__ + ": " + str(exc))
        return result
    result.update(validated=True, reason_code="validated")
    return result



def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--request", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    try:
        request = json.loads(Path(args.request).read_text())
        result = probe(request)
    except Exception as exc:
        result = dict(installed=False, validated=False, reason_code="validation_failed",
                      diagnostics=type(exc).__name__ + ": " + str(exc))
    Path(args.output).write_text(json.dumps(result, sort_keys=True))
    return 0 if result["validated"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
