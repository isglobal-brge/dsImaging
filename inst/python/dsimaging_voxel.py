"""Private NIfTI feature-map production and independent publication validation.

One case, feature and image filter family at a time. execute(voxelBased=True)
retains at most that family's channels, never all requested features/cases.
"""
import copy
import hashlib
import json
import logging
from pathlib import Path
import time

import numpy as np
import SimpleITK as sitk
from radiomics import featureextractor, getFeatureClasses, imageoperations

# Match the admitted runner's two CPU slots without depending on an inherited
# environment variable (the SDK intentionally allowlists worker environment).
sitk.ProcessObject.SetGlobalDefaultNumberOfThreads(2)


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def geometry(image):
    return {"size": list(image.GetSize()), "spacing": list(image.GetSpacing()),
            "origin": list(image.GetOrigin()), "direction": list(image.GetDirection())}


def validate_options(parameters):
    v = parameters["voxelSetting"]
    if set(v) != {"kernelRadius", "maskedKernel", "initValue", "voxelBatch"}:
        raise ValueError("All voxel options must be sealed")
    for key in ("kernelRadius", "voxelBatch"):
        if type(v[key]) is not int or v[key] <= 0:
            raise ValueError("Invalid voxel integer")
    if type(v["maskedKernel"]) is not bool:
        raise ValueError("Invalid masked kernel")
    if v["initValue"] != "nan" and (type(v["initValue"]) not in (int, float) or not np.isfinite(v["initValue"])):
        raise ValueError("Invalid voxel initial value")
    if {"shape", "shape2D"} & set(parameters["featureClass"]):
        raise ValueError("PyRadiomics shape classes have no voxel implementation")


def enforce_limits(limits, parameters):
    required = {"kernel_radius", "voxel_batch", "input_voxels", "output_bytes", "memory_mb", "timeout_secs"}
    if not isinstance(limits, dict) or set(limits) != required or any(
            type(v) not in (int, float) or not np.isfinite(v) or v < 1 for v in limits.values()):
        raise ValueError("Administrator voxel limits are required")
    v = parameters["voxelSetting"]
    if v["kernelRadius"] > limits["kernel_radius"] or v["voxelBatch"] > limits["voxel_batch"]:
        raise ValueError("Voxel settings exceed administrator limits")
    # Hard per-process ceilings also bound texture matrices and preprocessing,
    # whose peak allocations cannot be inferred from voxelBatch alone.
    import resource
    import signal
    soft, hard = resource.getrlimit(resource.RLIMIT_AS)
    limit = int(limits["memory_mb"] * 1024 ** 2)
    if soft != resource.RLIM_INFINITY:
        limit = min(limit, soft)
    resource.setrlimit(resource.RLIMIT_AS, (limit, hard))
    def expired(signum, frame):
        raise TimeoutError("Voxel extraction time budget exceeded")
    signal.signal(signal.SIGALRM, expired)
    signal.alarm(int(limits["timeout_secs"]))


class CalculationErrors(logging.Handler):
    def emit(self, record):
        if record.levelno >= logging.ERROR:
            raise RuntimeError("PyRadiomics could not calculate a requested feature")


def support_image(extractor, image, mask):
    settings = dict(extractor.settings, voxelBased=True)
    img, msk = extractor.loadImage(image, mask, **settings)
    _, corrected = imageoperations.checkMask(img, msk, **settings)
    if corrected is not None:
        msk = corrected
    if settings.get("resegmentRange") is not None:
        msk = imageoperations.resegmentMask(img, msk, **settings)
        imageoperations.checkMask(img, msk, **settings)
    return msk


def roi_statistics(values):
    if values.size == 0 or not np.isfinite(values).all():
        return None  # Whole-patient missingness, never silently drop voxels.
    q = np.quantile(values, [0.25, 0.5, 0.75], method="linear")
    return dict(zip(("mean", "q25", "q50", "q75"), [float(values.mean()), *map(float, q)]))


def extract_maps(pairs, extractor, selected, output, settings_hash, limits):
    parameters = extractor.dsimaging_parameters
    enforce_limits(limits, parameters)
    root = Path(output)
    root.mkdir(parents=True, exist_ok=True)
    init = parameters["voxelSetting"]["initValue"]
    samples, total_bytes = [], 0
    started = time.monotonic()
    handler = CalculationErrors()
    logging.getLogger("radiomics").addHandler(handler)
    try:
        for case_index, (image_path, mask_path, sid) in enumerate(pairs):
            reader = sitk.ImageFileReader()
            reader.SetFileName(str(image_path)); reader.ReadImageInformation()
            if np.prod(reader.GetSize(), dtype=np.float64) > limits["input_voxels"]:
                raise ValueError("Source image exceeds voxel budget")
            source = reader.Execute()
            support = support_image(extractor, image_path, mask_path)
            case_dir = root / ("case_%06d" % case_index)
            case_dir.mkdir(exist_ok=True)
            records, maps, found = [], {}, set()
            def record(path):
                nonlocal total_bytes
                total_bytes += path.stat().st_size
                if total_bytes > limits["output_bytes"]:
                    raise ValueError("Map output exceeds administrator byte budget")
                records.append({"path": path.relative_to(root).as_posix(),
                                "size": path.stat().st_size, "sha256": sha256(path)})
            for image_type in parameters["imageType"]:
                for cls, requested in parameters["featureClass"].items():
                    features = requested or [name for name, deprecated in getFeatureClasses()[cls].getFeatureNames().items() if not deprecated]
                    for feature in features:
                        if selected and not any(name.endswith("_%s_%s" % (cls, feature)) for name in selected):
                            continue
                        p = copy.deepcopy(parameters)
                        p["featureClass"] = {cls: [feature]}
                        p["imageType"] = {image_type: p["imageType"][image_type]}
                        current = featureextractor.RadiomicsFeatureExtractor(p)
                        result = current.execute(image_path, mask_path, voxelBased=True)
                        for name, value in result.items():
                            if name.startswith("diagnostics_") or (selected and name not in selected):
                                continue
                            if not isinstance(value, sitk.Image) or name in found:
                                raise ValueError("Invalid or duplicated feature map")
                            found.add(name)
                            # Filters can override the feature label. Preprocessing
                            # still uses global settings, exactly as execute does.
                            label = p["imageType"][image_type].get("label", p["setting"].get("label", 1))
                            cropped_support = sitk.Resample(sitk.Cast(support == label, sitk.sitkUInt8),
                                value, sitk.Transform(), sitk.sitkNearestNeighbor, 0, sitk.sitkUInt8)
                            native_support = sitk.Resample(cropped_support, source, sitk.Transform(),
                                sitk.sitkNearestNeighbor, 0, sitk.sitkUInt8)
                            support_array = sitk.GetArrayFromImage(native_support) > 0
                            if not support_array.any():
                                raise ValueError("Feature map has no source-grid ROI support")
                            support_path = case_dir / ("support_%06d.nii.gz" % len(maps))
                            sitk.WriteImage(native_support, str(support_path))
                            record(support_path)
                            native = sitk.Resample(value, source, sitk.Transform(), sitk.sitkNearestNeighbor, init, sitk.sitkFloat64)
                            arr = sitk.GetArrayFromImage(native)
                            arr[~support_array] = init
                            native = sitk.GetImageFromArray(arr); native.CopyInformation(source)
                            path = case_dir / ("map_%06d.nii.gz" % len(maps))
                            sitk.WriteImage(native, str(path))
                            record(path)
                            maps[name] = {"file": path.relative_to(root).as_posix(),
                                          "support": support_path.relative_to(root).as_posix(),
                                          "extraction_geometry": geometry(value),
                                          "roi": roi_statistics(arr[support_array])}
                            del native, arr, cropped_support, native_support, support_array
                        del result, current
            if not maps or (selected and set(selected) != found):
                raise ValueError("Requested voxel feature maps are missing")
            if samples and set(maps) != set(samples[0]["maps"]):
                raise ValueError("Voxel feature schema differs between cases")
            samples.append({"sample_id": sid, "primary": next(iter(maps.values()))["file"],
                            "files": [r["path"] for r in records], "file_integrity": records,
                            "support": next(iter(maps.values()))["support"], "maps": maps,
                            "source_geometry": geometry(source),
                            "source_sha256": sha256(image_path), "mask_sha256": sha256(mask_path)})
            del source, support
    finally:
        logging.getLogger("radiomics").removeHandler(handler)
        import signal
        signal.alarm(0)
    manifest = {"schema_version": 1, "artifact_type": "voxel_map_root",
                "effective_settings_hash": settings_hash, "map_geometry": "source_nearest", "samples": samples}
    (root / "dsimaging_output_manifest.json").write_text(json.dumps(manifest, sort_keys=True, allow_nan=False))
    from dsimaging_utils import package_versions
    (root / "extraction_summary.json").write_text(json.dumps({
        "effective_settings_hash": settings_hash, "format": "nifti_maps", "n_samples": len(samples),
        "n_features": len(samples[0]["maps"]), "elapsed_seconds": time.monotonic() - started,
        "output_bytes": total_bytes, "versions": package_versions(["radiomics", "SimpleITK", "numpy"])}))


def validate_maps(root):
    """Re-read every NIfTI and recompute private ROI statistics before publication."""
    root = Path(root)
    manifest = json.loads((root / "dsimaging_output_manifest.json").read_text())
    for sample in manifest["samples"]:
        def read_native(path):
            reader = sitk.ImageFileReader()
            reader.SetFileName(str(path)); reader.ReadImageInformation()
            if list(reader.GetSize()) != sample["source_geometry"]["size"]:
                raise ValueError("Feature map size changed")
            return reader.Execute()
        for name, item in sample["maps"].items():
            support = read_native(root / item["support"])
            support_array = sitk.GetArrayFromImage(support)
            if not np.isin(support_array, [0, 1]).all() or not support_array.any():
                raise ValueError("Invalid voxel ROI support")
            path = root / item["file"]
            img = read_native(path)
            # NIfTI stores affine components at float32 precision.
            for field, values in geometry(img).items():
                if not np.allclose(values, sample["source_geometry"][field], rtol=1e-6, atol=1e-5):
                    raise ValueError("Feature map geometry changed")
                if not np.allclose(values, geometry(support)[field], rtol=1e-6, atol=1e-5):
                    raise ValueError("Feature map support is misaligned")
            # SimpleITK decodes NaN to zero in NIfTI. Use raw NIfTI values for
            # statistics/validation so failed or missing voxels cannot become zero.
            values = nifti_values(path)
            stats = roi_statistics(values[support_array > 0])
            expected = item["roi"]
            if (stats is None) != (expected is None) or (stats is not None and (
                    set(stats) != set(expected) or not all(np.isclose(stats[k], expected[k], rtol=1e-10, atol=1e-10) for k in stats))):
                raise ValueError("Feature map ROI measurements changed")
    return True


def nifti_values(path):
    # Our writer emits scalar float64 single-file NIfTI-1. Read its voxels
    # directly, retaining NaN (SimpleITK replaces it with zero when decoding).
    import gzip
    import struct
    opener = gzip.open if str(path).endswith(".gz") else open
    with opener(path, "rb") as stream:
        header = stream.read(348)
        endian = "<" if struct.unpack("<i", header[:4])[0] == 348 else ">"
        dims = struct.unpack(endian + "8h", header[40:56])
        dtype = struct.unpack(endian + "h", header[70:72])[0]
        offset, slope, intercept = struct.unpack(endian + "3f", header[108:120])
        if dtype != 64 or dims[0] not in (2, 3) or offset < 352 or (slope not in (0, 1)) or intercept != 0:
            raise ValueError("Unsupported feature-map NIfTI encoding")
        stream.read(int(offset) - 348)
        shape = tuple(reversed(dims[1:dims[0] + 1]))
        count = int(np.prod(shape))
        raw = stream.read(count * 8 + 1)
        if len(raw) != count * 8:
            raise ValueError("Feature-map byte count is invalid")
        return np.frombuffer(raw, dtype=endian + "f8").reshape(shape)


if __name__ == "__main__":
    import sys
    import resource
    import signal
    budget = int(float(sys.argv[2]) * 1024**2) if len(sys.argv) > 2 else 6144 * 1024**2
    soft, hard = resource.getrlimit(resource.RLIMIT_AS)
    resource.setrlimit(resource.RLIMIT_AS, (min(budget, soft) if soft != resource.RLIM_INFINITY else budget, hard))
    signal.alarm(300)
    validate_maps(sys.argv[1])
