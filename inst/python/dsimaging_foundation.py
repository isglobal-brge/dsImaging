#!/usr/bin/env python3
"""Frozen Pai CT feature extraction, with local preprocessing before delegation.

The research profile follows the 2023 SimpleITK dataset/extraction pipeline.
The two package profiles retain the separate 0.0.1a21 and 1f1c0c8 transforms;
neither package profile reproduces the released feature tables. Real-weight parity is a
separate gate, exercised by pod/run_pai_parity.py, never inferred from tests.
Only a fixed 50x50x50 float32 patch and a fresh random token leave preprocessing.
"""
import argparse
from array import array
import csv
import errno
import hashlib
import io
import json
import math
import os
from pathlib import Path
import pickle
import re
import shutil
import struct
import sys
import tempfile
import zipfile

HISTORICAL = "pai_ct_historical_a21"
CURRENT = "pai_ct_current_1f1c0c8"
RESEARCH = "pai_ct_research_sitk_v1"
SYNTHETIC = "pai_ct_synthetic_v1"
PROFILES = (RESEARCH, HISTORICAL, CURRENT, SYNTHETIC)
RISK_THRESHOLD = 0.460321433153684
ENCODER_SHA256 = "8cc92ec452d1099a6de6bbfdb9e124c79d750e513a86ce6be6d91d187aca4bc2"
HEAD_SHA256 = "cc9302aee752c2ebe8289e1456da49dc258fb26ef8d2ec2645b05889f29e4da9"
PATCH_SHAPE = (1, 50, 50, 50)
PATCH_BYTES = 50 ** 3 * 4
FEATURES = ["feature_%04d" % i for i in range(1, 4097)]


def sha256_file(path):
    value = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def stage_bundle_file(source, destination):
    """Prefer a zero-copy link, supporting separately mounted worker inputs."""
    try:
        os.link(source, destination)
    except OSError as error:
        if error.errno != errno.EXDEV:
            raise
        # A worker may mount input artifacts and its temporary directory on
        # different devices. Keep memory bounded; bundle verification below
        # still checks every staged byte before model deserialisation.
        with open(source, "rb") as src, open(destination, "xb") as dst:
            shutil.copyfileobj(src, dst, length=1024 * 1024)


def profile_contract(profile):
    if profile not in PROFILES:
        raise ValueError("Unapproved foundation profile")
    if profile == RESEARCH:
        return dict(schema_version=1, profile=profile, patch_shape=list(PATCH_SHAPE),
                    feature_order="feature_0001..feature_4096", seed="LPS millimetres",
                    upstream_commit="d1bdf822a6e9d67ab54fe9752f5326aefbcbcc40",
                    upstream_pipeline="SSLRadiomicsDataset; experiments/extract_features.yaml; task3 orient=False",
                    order=["SimpleITK_ReadImage_float32_HU",
                           "resample_1mm_linear_native_origin_direction_round_size_times_spacing_default_HU_-1024",
                           "physical_LPS_seed_to_continuous_index_truncate_toward_zero",
                           "SimpleITK_slice_center_minus25_to_center_plus25",
                           "DICOMOrient_patch_LPS", "array_zyx_channel_first",
                           "symmetric_pad_raw_HU_0_to_50", "normalize_(HU+1024)/3072_unclipped"],
                    input_dtype_note="float32 before interpolation, numerically validated against four released rows",
                    synthetic_only=False, risk="1 - Pr(class 1: survival)", risk_threshold=RISK_THRESHOLD)
    # Keep existing contracts and hashes immutable for already admitted jobs.
    return dict(schema_version=1, profile=profile, patch_shape=list(PATCH_SHAPE),
                feature_order="feature_0001..feature_4096", seed="LPS millimetres",
                historical_package="0.0.1a21", current_commit="1f1c0c8725c110c9c70cb466467a55e3160760c9",
                historical_order=["ITKReader", "channel_first", "spacing_1mm_bilinear_align_corners_diagonal_border",
                                  "clip_-1024_3072_scale_0_1", "orientation_LPS", "seed_crop_50_truncate_toward_zero",
                                  "transpose_0_3_2_1", "symmetric_zero_pad_50"],
                current_order=["ITKReader", "channel_first", "normalize_(HU+1024)/3072_unclipped",
                               "spacing_1mm_linear_align_corners_diagonal_zeros", "orientation_LPS",
                               "seed_crop_50_truncate_toward_zero", "transpose_0_3_2_1", "symmetric_zero_pad_50"],
                synthetic_only=profile == SYNTHETIC,
                risk="1 - Pr(class 1: survival)", risk_threshold=RISK_THRESHOLD)


def profile_sha256(profile):
    return hashlib.sha256(json.dumps(profile_contract(profile), sort_keys=True,
                                    separators=(",", ":")).encode()).hexdigest()


def model_content_sha256(profile):
    # Unlike a local registry manifest, this identity excludes installer dates,
    # filesystem locations and source mirrors, so identical models can be meta-analysed.
    identity = (dict(network="synthetic_pool8_tanh4096_v1", weights="((i+1)*(k+3)%17-8)/32",
                     head="death_risk=sigmoid(8*(mean_nonzero_patch-0.4))") if profile == SYNTHETIC else
                dict(network="monai_resnet50_3d_c1_widen2_stride2_feed_forward_false",
                     encoder_sha256=ENCODER_SHA256, head_sha256=HEAD_SHA256,
                     head="4096-feature logistic; death risk=1-Pr(class1)"))
    return hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _finite_seed(seed):
    if not isinstance(seed, (tuple, list)) or len(seed) != 3 or not all(
            isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) for v in seed):
        raise ValueError("Tumour seed must be three finite LPS millimetre coordinates")
    return tuple(float(x) for x in seed)


def preprocess_research(path, seed):
    """2023 SSLRadiomicsDataset geometry, using floating-point HU volumes.

    Source: AIM-Harvard/foundation-cancer-image-biomarker at d1bdf822,
    fmcib/datasets/{utils,ssl_radiomics_dataset}.py and
    experiments/extract_features.yaml (task 3: orient=False).
    Original conversion/runtime metadata are not published. Float resampling
    reproduces the retained released rows; retaining integer CT type does not.
    """
    import numpy as np
    import SimpleITK as sitk
    import torch
    from monai import transforms as T
    seed = _finite_seed(seed)
    image = sitk.ReadImage(str(path), sitk.sitkFloat32)
    if image.GetDimension() != 3 or image.GetNumberOfComponentsPerPixel() != 1:
        raise ValueError("Research preprocessing requires a scalar 3D CT")
    size = [int(round(n * spacing)) for n, spacing in zip(image.GetSize(), image.GetSpacing())]
    image = sitk.Resample(image, size, sitk.Transform(), sitk.sitkLinear,
                          image.GetOrigin(), [1.0, 1.0, 1.0], image.GetDirection(),
                          -1024.0, sitk.sitkFloat32)
    center = [int(x) for x in image.TransformPhysicalPointToContinuousIndex(seed)]
    crop = sitk.SliceImageFilter()
    crop.SetStart([c - 25 for c in center])
    crop.SetStop([c + 25 for c in center])
    patch = sitk.DICOMOrient(crop.Execute(image), "LPS")
    # GetArrayFromImage already supplies z,y,x. The 2023 graph pads raw HU
    # before normalization: padded zero HU becomes 1/3, not normalized zero.
    value = torch.from_numpy(sitk.GetArrayFromImage(patch)).unsqueeze(0)
    value = T.SpatialPad((50, 50, 50))(value)
    value = T.NormalizeIntensity(subtrahend=-1024, divisor=3072)(value)
    if tuple(value.shape) != PATCH_SHAPE or not bool(torch.isfinite(value).all()):
        raise ValueError("Research preprocessing did not produce a finite 50-cube")
    return np.asarray(value.detach().cpu(), dtype="<f4").tobytes(order="C")


def preprocess_real(path, seed, profile=RESEARCH):
    """Apply the selected full-volume resampling recipe before cropping.

    Pre-cropping the native CT can change resampling grids and edge values.
    Therefore this entire transform runs at the site, and the final tensor is the
    delegation ROI. No full volume, physical coordinates or source header travels.
    """
    if profile == RESEARCH:
        return preprocess_research(path, seed)
    if profile not in (HISTORICAL, CURRENT):
        raise ValueError("A real preprocessing profile is required")
    seed = _finite_seed(seed)
    import numpy as np
    import torch
    from monai import transforms as T
    from dsimaging_foundation_seed import SeedBasedPatchCropd
    transforms = [T.LoadImaged(keys=["image_path"], image_only=True, reader="ITKReader"),
                  T.EnsureChannelFirstd(keys=["image_path"])]
    if profile == HISTORICAL:
        transforms += [T.Spacingd(keys=["image_path"], pixdim=1, mode="bilinear", align_corners=True, diagonal=True),
                       T.ScaleIntensityRanged(keys=["image_path"], a_min=-1024, a_max=3072,
                                              b_min=0, b_max=1, clip=True)]
    else:
        transforms += [T.NormalizeIntensityd(keys=["image_path"], subtrahend=-1024, divisor=3072),
                       T.Spacingd(keys=["image_path"], pixdim=1, padding_mode="zeros", mode="linear",
                                  align_corners=True, diagonal=True)]
    transforms += [T.Orientationd(keys=["image_path"], axcodes="LPS"),
                   SeedBasedPatchCropd(keys=["image_path"], roi_size=(50, 50, 50),
                                       coord_orientation="LPS", global_coordinates=True),
                   T.SelectItemsd(keys=["image_path"]),
                   T.Transposed(keys=["image_path"], indices=(0, 3, 2, 1)),
                   T.SpatialPadd(keys=["image_path"], spatial_size=(50, 50, 50))]
    value = T.Compose(transforms)(dict(image_path=str(path), coordX=seed[0], coordY=seed[1], coordZ=seed[2]))["image_path"]
    value = value.as_tensor() if hasattr(value, "as_tensor") else torch.as_tensor(value)
    if tuple(value.shape) != PATCH_SHAPE or not bool(torch.isfinite(value).all()):
        raise ValueError("Preprocessing did not produce a finite 50-cube")
    return np.asarray(value.detach().cpu(), dtype="<f4").tobytes(order="C")


def preprocess_synthetic(path, seed):
    """Dependency-free 1mm JSON CT fixture; NOT an implementation of MONAI resampling."""
    document = json.loads(Path(path).read_text())
    if (document.get("schema_version") != 1 or document.get("modality") != "CT" or
            document.get("spacing") != [1, 1, 1] or set(document) != {
                "schema_version", "modality", "shape", "spacing", "origin_lps", "values"}):
        raise ValueError("Synthetic CT requires the explicit unit-spacing JSON contract")
    shape = document["shape"]  # z, y, x storage
    if len(shape) != 3 or any(type(n) is not int or n < 1 or n > 128 for n in shape):
        raise ValueError("Invalid synthetic CT shape")
    values = document["values"]
    if len(values) != math.prod(shape) or not all(isinstance(v, (int, float)) and math.isfinite(v) for v in values):
        raise ValueError("Invalid synthetic CT voxels")
    origin = _finite_seed(document["origin_lps"])
    center = [int(s - o) for s, o in zip(_finite_seed(seed), origin)][::-1]
    if any(c < 0 or c >= n for c, n in zip(center, shape)):
        raise ValueError("Synthetic seed is outside its CT")
    bounds = [(max(c - 25, 0), min(c + 25, n)) for c, n in zip(center, shape)]
    padding = [(50 - hi + lo) // 2 for lo, hi in bounds]
    output = array("f", [0.0]) * (50 ** 3)
    for z in range(*bounds[0]):
        for y in range(*bounds[1]):
            for x in range(*bounds[2]):
                i = (z * shape[1] + y) * shape[2] + x
                j = ((z - bounds[0][0] + padding[0]) * 50 + y - bounds[1][0] + padding[1]) * 50 + x - bounds[2][0] + padding[2]
                output[j] = max(0.0, min(1.0, (values[i] + 1024.0) / 4096.0))
    if sys.byteorder != "little":
        output.byteswap()
    return output.tobytes()


def prepare_patches(spec, archive):
    """Private local preparation; the spec contains admitted paths and never travels."""
    profile = spec["profile"]
    if profile not in PROFILES or not spec.get("cases"):
        raise ValueError("Invalid preparation contract")
    cases = []
    seen = set()
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as target:
        for case in spec["cases"]:
            token = case["token"]
            if not re.fullmatch(r"[a-f0-9]{32}", token) or token in seen:
                raise ValueError("Invalid or duplicated per-job pseudonym")
            seen.add(token)
            path = Path(case["image_path"])
            if path.is_symlink() or not path.is_file() or path.stat().st_size != case["size"] or sha256_file(path) != case["sha256"]:
                raise ValueError("Admitted CT bytes no longer match their content seal")
            raw = (preprocess_synthetic(path, case["seed_lps"]) if profile == SYNTHETIC else
                   preprocess_real(path, case["seed_lps"], profile))
            if sha256_file(path) != case["sha256"]:
                raise ValueError("Admitted CT changed during preprocessing")
            name = token + ".f32"
            target.writestr(name, raw)
            cases.append(dict(token=token, path=name, size=PATCH_BYTES, sha256=hashlib.sha256(raw).hexdigest()))
        manifest = dict(schema_version=1, profile=profile, preprocessing_sha256=profile_sha256(profile),
                        patch_shape=list(PATCH_SHAPE), dtype="float32-little-endian", cases=cases,
                        minimisation="site-preprocessed seed ROI; no headers, coordinates or source identities")
        target.writestr("manifest.json", json.dumps(manifest, sort_keys=True))
    return manifest


def read_patches(archive, profile):
    with zipfile.ZipFile(archive) as source:
        manifest = json.loads(source.read("manifest.json"))
        if (manifest.get("schema_version") != 1 or manifest.get("profile") != profile or
                manifest.get("preprocessing_sha256") != profile_sha256(profile) or
                manifest.get("patch_shape") != list(PATCH_SHAPE) or
                manifest.get("dtype") != "float32-little-endian"):
            raise ValueError("Patch preprocessing provenance is invalid")
        cases = manifest.get("cases", [])
        if not cases or len(cases) > 10000:
            raise ValueError("Invalid patch roster")
        names = [c["path"] for c in cases]
        if len(set(names)) != len(names) or sorted(source.namelist()) != sorted(names + ["manifest.json"]):
            raise ValueError("Unexpected or duplicated patch archive member")
        for case in cases:
            if (not re.fullmatch(r"[a-f0-9]{32}", case["token"]) or case["path"] != case["token"] + ".f32" or
                    case["size"] != PATCH_BYTES or source.getinfo(case["path"]).file_size != PATCH_BYTES):
                raise ValueError("Invalid patch member")
            raw = source.read(case["path"])
            if hashlib.sha256(raw).hexdigest() != case["sha256"]:
                raise ValueError("Patch content checksum mismatch")
            yield case["token"], raw


def synthetic_network(raw):
    """Tiny fixed 8-channel pooled network followed by a frozen 4096-output layer.

    This explicitly synthetic model never loads or impersonates Pai's weights.
    Nonzero mean makes small padded fixture volumes useful for regression tests.
    """
    values = array("f")
    values.frombytes(raw)
    if sys.byteorder != "little":
        values.byteswap()
    if len(values) != 50 ** 3 or not all(math.isfinite(v) for v in values):
        raise ValueError("Invalid synthetic network tensor")
    nonzero = [v for v in values if v != 0]
    channels = [sum(nonzero[i::8]) / max(1, len(nonzero[i::8])) for i in range(8)]
    features = [math.tanh(sum(channels[k] * (((i + 1) * (k + 3)) % 17 - 8) / 32 for k in range(8)))
                for i in range(4096)]
    # Fixed positive score direction and a threshold-crossing fixture head.
    features[0] = sum(channels) / 8
    logit_survival = 8 * (0.4 - features[0])
    return features, 1.0 - 1.0 / (1.0 + math.exp(-logit_survival))


class _FrozenLogistic:
    pass


class _HeadUnpickler(pickle.Unpickler):
    """Narrow reader for the digest-pinned released NumPy/sklearn head."""
    def find_class(self, module, name):
        import numpy as np
        permitted = {("sklearn.linear_model._logistic", "LogisticRegression"): _FrozenLogistic,
                     ("numpy.core.multiarray", "_reconstruct"): np.core.multiarray._reconstruct,
                     ("numpy", "ndarray"): np.ndarray, ("numpy", "dtype"): np.dtype,
                     ("numpy.core.multiarray", "scalar"): np.core.multiarray.scalar}
        if (module, name) not in permitted:
            raise ValueError("Unexpected object in frozen logistic head")
        return permitted[module, name]


def load_head(path):
    import numpy as np
    if Path(path).stat().st_size != 81638 or sha256_file(path) != HEAD_SHA256:
        raise ValueError("Frozen head does not match the published artifact")
    with open(path, "rb") as stream:
        head = _HeadUnpickler(stream).load()
    coef, intercept = np.asarray(head.coef_), np.asarray(head.intercept_)
    if (not isinstance(head, _FrozenLogistic) or coef.shape != (1, 4096) or intercept.shape != (1,) or
            not np.array_equal(head.classes_, [0, 1]) or not np.isfinite(coef).all() or not np.isfinite(intercept).all()):
        raise ValueError("Frozen logistic head shape, classes or coefficients are invalid")
    return coef[0], float(intercept[0])


def real_network(bundle, device="cpu"):
    import torch
    from monai.networks.nets import resnet50
    root = Path(bundle["path"])
    runtime = bundle["manifest"]["runtime"]
    weights = root / runtime["encoder"]
    if weights.stat().st_size != 738451713 or sha256_file(weights) != ENCODER_SHA256:
        raise ValueError("Encoder does not match the published checkpoint")
    coef, intercept = load_head(root / runtime["head"])
    # Same widened ResNet50 architecture as the a21 resnet50(device='cpu') API.
    network = resnet50(pretrained=False, n_input_channels=1, widen_factor=2,
                       conv1_t_stride=2, feed_forward=False).to(device).eval()
    checkpoint = torch.load(weights, map_location=device, weights_only=True)
    if "trunk_state_dict" in checkpoint:
        state = checkpoint["trunk_state_dict"]
    elif "state_dict" in checkpoint:
        state = {k.replace("model.backbone.", ""): v for k, v in checkpoint["state_dict"].items()}
    else:
        raise ValueError("Encoder state dictionary is missing")
    missing, unexpected = network.load_state_dict(state, strict=False)
    if missing or unexpected:
        raise ValueError("Encoder parameters do not exactly cover the frozen architecture")
    return network, coef, intercept


def infer(archive, output, profile=RESEARCH, model_root=None, registry=None, device="cpu"):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    if profile not in PROFILES:
        raise ValueError("Unapproved foundation profile")
    model_digest = "synthetic-no-clinical-model"
    if profile != SYNTHETIC:
        from dsimaging_model_bundles import verify_bundle, install_offline_guard
        bundle = verify_bundle("fmcib", "pai-ct-v1", root=model_root, registry=registry)
        model_digest = bundle["manifest_sha256"]
        install_offline_guard()
        network, coef, intercept = real_network(bundle, device)
        import numpy as np
        import torch
    count = 0
    with open(output / "features.csv", "w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["sample_id"] + FEATURES + ["risk_score", "risk_group"])
        for token, raw in read_patches(archive, profile):
            if profile == SYNTHETIC:
                features, risk = synthetic_network(raw)
            else:
                values = np.frombuffer(raw, dtype="<f4").copy().reshape((1,) + PATCH_SHAPE)
                if not np.isfinite(values).all():
                    raise ValueError("Nonfinite prepared tensor")
                with torch.inference_mode():
                    features = network(torch.from_numpy(values).to(device)).detach().cpu().numpy().reshape(-1)
                if features.shape != (4096,) or not np.isfinite(features).all():
                    raise ValueError("Invalid encoder output")
                logit = float(np.dot(features.astype(np.float64), coef) + intercept)
                risk = math.exp(-logit) / (1.0 + math.exp(-logit)) if logit >= 0 else 1.0 / (1.0 + math.exp(logit))
            writer.writerow([token] + list(features) + [risk, int(risk > RISK_THRESHOLD)])
            count += 1
    summary = dict(schema_version=1, profile=profile, preprocessing_sha256=profile_sha256(profile),
                   model_manifest_sha256=model_digest, model_content_sha256=model_content_sha256(profile),
                   standin=profile == SYNTHETIC, n_features=4096,
                   n_cases=count, risk_threshold=RISK_THRESHOLD, feature_order="feature_0001..feature_4096",
                   risk_definition="1 - Pr(class 1: survival)", real_weight_parity="not_established_by_this_run")
    (output / "foundation_summary.json").write_text(json.dumps(summary, sort_keys=True))
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--request")
    parser.add_argument("--output", required=True)
    parser.add_argument("--prepare")
    parser.add_argument("--models-root")
    parser.add_argument("--registry")
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    args = parser.parse_args()
    if args.prepare:
        prepare_patches(json.loads(Path(args.prepare).read_text()), args.output)
    else:
        request = json.loads(Path(args.request).read_text())
        if request.get("schema_version") != 1 or set(request.get("params", {})) != {"profile"}:
            raise ValueError("Invalid foundation runner request")
        profile = request["params"]["profile"]
        if profile == SYNTHETIC:
            if set(request["inputs"]) != {"patches"}:
                raise ValueError("Synthetic inference received unexpected model inputs")
            infer(request["inputs"]["patches"]["path"], args.output, profile, device=args.device)
        else:
            # Reconstruct the verified bundle entirely from typed, staged inputs.
            # Hard links avoid a second 738MB checkpoint copy within the worker.
            if set(request["inputs"]) != {"patches", "model_manifest", "model_registry", "encoder", "head"}:
                raise ValueError("Frozen inference requires the complete pinned model bundle")
            with tempfile.TemporaryDirectory(prefix="foundation-bundle-") as temporary:
                root = Path(temporary)
                bundle_dir = root / "fmcib/pai-ct-v1"
                registry = root / "registry/fmcib"
                bundle_dir.mkdir(parents=True)
                registry.mkdir(parents=True)
                manifest_path = request["inputs"]["model_manifest"]["path"]
                manifest = json.loads(Path(manifest_path).read_text())
                from dsimaging_model_bundles import _manifest
                _manifest(manifest, "fmcib", "pai-ct-v1")
                stage_bundle_file(manifest_path, bundle_dir / "manifest.json")
                stage_bundle_file(request["inputs"]["model_registry"]["path"], registry / "pai-ct-v1.json")
                for role in ("encoder", "head"):
                    destination = bundle_dir / manifest["runtime"][role]
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    stage_bundle_file(request["inputs"][role]["path"], destination)
                infer(request["inputs"]["patches"]["path"], args.output, profile,
                      root, root / "registry", args.device)


if __name__ == "__main__":
    main()
