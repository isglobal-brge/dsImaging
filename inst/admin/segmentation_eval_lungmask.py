#!/usr/bin/env python3
"""Administrator fixture preparation and independent LungMask validation.

This program operates on site-local images. It is not a DataSHIELD endpoint.
The analyst example consumes the resulting collection through its resource.
"""
import argparse
import csv
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import urllib.request
import zipfile

PYTHON = Path(__file__).resolve().parents[1] / "python"
sys.path.insert(0, str(PYTHON))
WEIGHT_SHA256 = "d5d2fc3df432115933491f115b283e94d1f5c841c0e82f6e7bd2d65d3ccde69f"
CODE_COMMIT = "0653c7019200eb27253c540f731583466fc3c304"
LABEL_MAP = {"right_lung": {"prediction": 1, "reference": 1},
             "left_lung": {"prediction": 2, "reference": 2}}


def sha256(path):
    value = hashlib.sha256()
    with open(path, "rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def extract_dicoms(archive, directory):
    """Extract only DICOM members to generated local filenames."""
    paths = []
    with zipfile.ZipFile(archive) as source:
        for member in source.infolist():
            if member.is_dir() or not member.filename.lower().endswith(".dcm"):
                continue
            path = directory / (str(len(paths)) + ".dcm")
            path.write_bytes(source.read(member))
            paths.append(str(path))
    if not paths:
        raise ValueError("Archive contains no DICOM objects")
    return paths


def prepare_case(patient, ct_zip, rt_zip, output, roi_map, slice_tolerance_mm=1e-4,
                 overlap="error"):
    import cv2
    import numpy as np
    import pydicom
    import SimpleITK as sitk
    from dsimaging_dicom import validate_rtstruct
    from rt_utils import RTStructBuilder

    if (not isinstance(roi_map, dict) or not roi_map
            or any(not isinstance(name, str) or not name for name in roi_map)
            or any(type(value) is not int or value < 1 or value > 2147483647
                   for value in roi_map.values())
            or len(set(roi_map.values())) != len(roi_map)):
        raise ValueError("ROI map must contain unique positive signed-32-bit integer values")
    if overlap not in ("error", "bitset"):
        raise ValueError("Overlap handling must be error or bitset")
    if overlap == "bitset" and any(v & (v - 1) for v in roi_map.values()):
        raise ValueError("Bitset ROI values must be distinct powers of two")

    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="lctsc-") as temporary:
        stage = Path(temporary)
        (stage / "ct").mkdir()
        (stage / "rt").mkdir()
        paths = extract_dicoms(ct_zip, stage / "ct")
        objects = [pydicom.dcmread(path, stop_before_pixels=True) for path in paths]
        first = objects[0]
        if any(str(obj.PatientID) != patient or str(obj.Modality) != "CT" for obj in objects):
            raise ValueError("CT patient/modality mismatch")
        for field in ("StudyInstanceUID", "SeriesInstanceUID", "FrameOfReferenceUID", "Rows", "Columns"):
            if len({str(getattr(obj, field)) for obj in objects}) != 1:
                raise ValueError("CT identity or grid is inconsistent")
        orientation = np.asarray(first.ImageOrientationPatient, float)
        spacing = np.asarray(first.PixelSpacing, float)
        normal = np.cross(orientation[:3], orientation[3:])
        if (not np.allclose(np.linalg.norm(orientation.reshape(2, 3), axis=1), 1)
                or not np.isclose(np.dot(orientation[:3], orientation[3:]), 0)
                or np.any(spacing <= 0)):
            raise ValueError("CT direction or spacing is invalid")
        positions = np.asarray([obj.ImagePositionPatient for obj in objects], float)
        order = np.argsort(positions @ normal)
        objects = [objects[int(index)] for index in order]
        paths = [paths[int(index)] for index in order]
        positions = positions[order]
        steps = np.diff(positions @ normal)
        if (len(steps) == 0 or np.any(steps <= 0) or not np.allclose(steps, steps[0], atol=1e-4)
                or not np.allclose(positions - positions[0],
                                   np.outer((positions - positions[0]) @ normal, normal), atol=1e-4)
                or any(not np.allclose(obj.ImageOrientationPatient, orientation, atol=1e-6)
                       or not np.allclose(obj.PixelSpacing, spacing, atol=1e-6) for obj in objects)):
            raise ValueError("CT series has missing/irregular slices or inconsistent geometry")
        sop_ids = [str(obj.SOPInstanceUID) for obj in objects]
        if len(set(sop_ids)) != len(objects):
            raise ValueError("CT SOP instance is duplicated")
        # This optional tag is absent in all three audited LCTSC samples. Where
        # supplied it must agree; completeness is checked against RT references.
        if any(hasattr(obj, "NumberOfSeriesRelatedInstances") and
               int(obj.NumberOfSeriesRelatedInstances) != len(objects) for obj in objects):
            raise ValueError("Declared CT series count disagrees")
        rt_paths = extract_dicoms(rt_zip, stage / "rt")
        if len(rt_paths) != 1:
            raise ValueError("Expected one RTSTRUCT per patient")
        rt = pydicom.dcmread(rt_paths[0])
        if str(rt.PatientID) != patient or str(rt.Modality) != "RTSTRUCT":
            raise ValueError("RTSTRUCT patient/modality mismatch")
        names = validate_rtstruct(rt, objects, slice_tolerance_mm=slice_tolerance_mm,
                                  rois=list(roi_map))
        if not set(roi_map).issubset(names):
            raise ValueError("Requested reference ROIs are unavailable")
        reader = sitk.ImageSeriesReader()
        reader.SetFileNames(paths)
        image = reader.Execute()
        largest = max(roi_map.values())
        reference_dtype = np.uint8 if largest <= 255 else (np.uint16 if largest <= 65535 else np.uint32)
        reference = np.zeros(tuple(reversed(image.GetSize())), dtype=reference_dtype)
        numbers = {str(item.ROIName): int(item.ROINumber) for item in rt.StructureSetROISequence}
        contour_rois = {int(item.ReferencedROINumber): item for item in rt.ROIContourSequence}
        independent = RTStructBuilder.create_from(str(stage / "ct"), rt_paths[0])
        raster_parity = {}
        overlap_voxels = {}
        for name, value in roi_map.items():
            polygons_by_slice = {}
            for contour in contour_rois[numbers[name]].ContourSequence:
                points = np.asarray(contour.ContourData, float).reshape(-1, 3)
                indices = np.asarray([image.TransformPhysicalPointToContinuousIndex(tuple(point))
                                      for point in points])
                z = sop_ids.index(str(contour.ContourImageSequence[0].ReferencedSOPInstanceUID))
                if not np.allclose(indices[:, 2], z,
                                   atol=slice_tolerance_mm / image.GetSpacing()[2], rtol=0):
                    raise ValueError("Contour slice association disagrees with image geometry")
                polygons_by_slice.setdefault(z, []).append(np.rint(indices[:, :2]).astype(np.int32))
            binary = np.zeros(reference.shape, dtype=np.uint8)
            for z, polygons in polygons_by_slice.items():
                cv2.fillPoly(binary[z], polygons, 1)
            overlap_voxels[name] = int(np.count_nonzero((reference > 0) & (binary > 0)))
            if not binary.any() or (overlap == "error" and overlap_voxels[name]):
                raise ValueError("Reference ROI is empty or overlaps another selected ROI")
            if overlap == "bitset":
                reference[binary > 0] |= value
            else:
                reference[binary > 0] = value
            roi_image = sitk.GetImageFromArray(binary)
            roi_image.CopyInformation(image)
            (output / "reference_rois").mkdir(exist_ok=True)
            sitk.WriteImage(roi_image, str(output / "reference_rois" / (str(value) + ".nii.gz")))
            # OpenCV and rt-utils expose rows, columns, slices. No x/y swap.
            rt_mask = np.transpose(independent.get_roi_mask_by_name(name), (2, 0, 1))
            raster_parity[name] = {"different_voxels": int(np.count_nonzero(binary != rt_mask)),
                "dice": float(2 * np.count_nonzero(binary & rt_mask) / (binary.sum() + rt_mask.sum()))}
        mask = sitk.GetImageFromArray(reference)
        mask.CopyInformation(image)
        image_path = output / "image.nii.gz"
        reference_path = output / "reference.nii.gz"
        sitk.WriteImage(image, str(image_path))
        sitk.WriteImage(mask, str(reference_path))
        provenance = {"patient_id": patient, "ct_archive_sha256": sha256(ct_zip),
            "rt_archive_sha256": sha256(rt_zip), "ct_series_uid": str(first.SeriesInstanceUID),
            "frame_uid": str(first.FrameOfReferenceUID), "sop_instance_uids": sop_ids,
            "ct_files": [{"sop_instance_uid": uid, "sha256": sha256(path)} for uid, path in zip(sop_ids, paths)],
            "spacing_xyz_mm": image.GetSpacing(), "direction": image.GetDirection(),
            "origin": image.GetOrigin(), "size_xyz": image.GetSize(), "roi_map": roi_map,
            "rasterization": "physical coordinates to continuous indices; rounded vertices; OpenCV fillPoly even-odd polygon filling",
            "contour_slice_tolerance_mm": slice_tolerance_mm,
            "overlap_handling": overlap, "overlap_with_preceding_rois_voxels": overlap_voxels,
            "independent_rt_utils_parity": raster_parity,
            "versions": {name: importlib.metadata.version(name) for name in ("SimpleITK", "pydicom", "opencv-python", "rt-utils")},
            "image_sha256": sha256(image_path), "reference_sha256": sha256(reference_path)}
        write_json(output / "source-provenance.json", provenance)
    return {"patient_id": patient, "site": patient.split("-")[2],
            "image": str(image_path.resolve()), "reference": str(reference_path.resolve())}


def prepare(args):
    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    roi_map = json.loads(args.roi_map)
    rows = []
    for path in sorted(Path(args.samples).glob("LCTSC-Test-*-CT.zip")):
        patient = path.name[:-len("-CT.zip")]
        if args.patient and patient not in args.patient:
            continue
        rows.append(prepare_case(patient, path, path.with_name(patient + "-RTSTRUCT.zip"), output / patient, roi_map))
    if not rows:
        raise ValueError("No selected complete LCTSC archive pairs")
    with (output / "cases.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(json.dumps({"prepared": len(rows), "manifest": str(output / "cases.csv")}))


def fetch(args):
    """Fetch one public test case; the full-cohort caller belongs on a pod."""
    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    rows = [row for row in csv.DictReader(open(args.series)) if row["patient_id"] == args.patient]
    if len(rows) != 2 or {row["modality"] for row in rows} != {"CT", "RTSTRUCT"}:
        raise ValueError("Patient must have one CT/RTSTRUCT pair in the pinned roster")
    receipts = []
    for row in rows:
        target = output / (row["patient_id"] + "-" + row["modality"] + ".zip")
        url = "https://nbia.cancerimagingarchive.net/nbia-api/services/v4/getImage?SeriesInstanceUID=" + row["series_uid"]
        if not target.exists():
            partial = target.with_suffix(".partial")
            started = time.monotonic()
            try:
                with urllib.request.urlopen(url, timeout=60) as source, partial.open("wb") as destination:
                    while True:
                        if time.monotonic() - started > 800:
                            raise TimeoutError("Per-series download time budget exhausted")
                        block = source.read(1024 * 1024)
                        if not block:
                            break
                        destination.write(block)
                partial.replace(target)
            finally:
                partial.unlink(missing_ok=True)
        with zipfile.ZipFile(target) as source:
            count = sum(x.filename.lower().endswith(".dcm") for x in source.infolist())
        if count != int(row["image_count"]):
            raise ValueError("Downloaded archive does not match pinned instance count")
        receipts.append(dict(row, url=url, sha256=sha256(target), bytes=target.stat().st_size))
    write_json(output / (args.patient + "-download.json"), receipts)
    print(json.dumps(receipts, indent=2))


def bundle(args):
    from dsimaging_model_bundles import install_bundle
    weight = Path(args.weight).resolve()
    if weight.stat().st_size != 124340403 or sha256(weight) != WEIGHT_SHA256:
        raise ValueError("R231 checkpoint differs from published release")
    recipe = json.loads((PYTHON.parent / "capabilities/recipes/lungmask-r231.json").read_text())
    recipe["files"][0]["url"] = weight.as_uri()
    with tempfile.TemporaryDirectory() as temporary:
        (Path(temporary) / "lungmask").mkdir()
        recipe_file = Path(temporary) / "lungmask/R231.json"
        write_json(recipe_file, recipe)
        result = install_bundle("lungmask", "R231", root=args.models, sources=temporary)
    print(json.dumps(result, indent=2))


def direct(args):
    import torch
    import SimpleITK as sitk
    from lungmask import LMInferer
    torch.set_num_threads(args.threads)
    image = sitk.ReadImage(args.image)
    inferer = LMInferer(modelname="R231", modelpath=args.weight,
        force_cpu=not args.gpu, batch_size=args.batch_size,
        volume_postprocessing=not args.no_postprocessing, tqdm_disable=True)
    result = sitk.GetImageFromArray(inferer.apply(image))
    result.CopyInformation(image)
    sitk.WriteImage(result, args.output)


def independent_metrics(prediction, reference):
    """Independent SciPy nearest-surface replay of the declared Dice/HD95."""
    import numpy as np
    import SimpleITK as sitk
    from scipy.ndimage import binary_erosion, generate_binary_structure
    from scipy.spatial import cKDTree
    image = sitk.ReadImage(prediction)
    a = sitk.GetArrayFromImage(image)
    b = sitk.GetArrayFromImage(sitk.ReadImage(reference))
    spacing = np.asarray(image.GetSpacing())[::-1]
    output = {}
    for name, mapping in LABEL_MAP.items():
        left, right = a == mapping["prediction"], b == mapping["reference"]
        points = []
        for binary in (left, right):
            surface = binary & ~binary_erosion(binary, generate_binary_structure(3, 1), border_value=0)
            points.append(np.argwhere(surface) * spacing)
        ab = cKDTree(points[1]).query(points[0], workers=1)[0]
        ba = cKDTree(points[0]).query(points[1], workers=1)[0]
        output[name] = {"dice": float(2 * np.count_nonzero(left & right) / (left.sum() + right.sum())),
                        "hd95_mm": float(max(np.quantile(ab, 0.95), np.quantile(ba, 0.95)))}
    return output


def validate(args):
    import numpy as np
    import SimpleITK as sitk
    from dsimaging_qc_metrics import segmentation_metrics
    rows = list(csv.DictReader(open(args.cases)))
    selected = [row for row in rows if row["patient_id"] == args.patient]
    if len(selected) != 1:
        raise ValueError("Select one unique patient from cases.csv")
    row = selected[0]
    output = Path(args.output).resolve() / row["patient_id"]
    output.mkdir(parents=True, exist_ok=True)
    environment = dict({key: value for key, value in os.environ.items()
                        if not key.startswith("DSHPC_CFG_")},
        OMP_NUM_THREADS=str(args.threads), MKL_NUM_THREADS=str(args.threads),
        OPENBLAS_NUM_THREADS=str(args.threads), PYTHONDONTWRITEBYTECODE="1",
        DSIMAGING_MODELS=str(Path(args.models).resolve()))
    # Avoid inheriting a stale site registry path into this admin-only check.
    environment["DSIMAGING_MODEL_REGISTRY"] = str(Path(args.models).resolve() / "registry")
    runner_command = [sys.executable, str(PYTHON / "dsimaging_seg_lungmask.py"),
        "--input", str(Path(row["image"]).parent), "--output", str(output / "runner"),
        "--image", row["image"], "--sample-id", row["patient_id"], "--model", "R231",
        "--batch-size", str(args.batch_size), "--tqdm-disable"]
    runner_command.append("--no-force-cpu" if args.gpu else "--force-cpu")
    runner_command.append("--no-volume-postprocessing" if args.no_postprocessing
                          else "--volume-postprocessing")
    runner_seconds = None
    if args.stage in ("all", "runner"):
        started = time.monotonic()
        with (output / "runner.log").open("w") as log:
            subprocess.run(runner_command, env=environment, stdout=log, stderr=subprocess.STDOUT,
                           check=True, timeout=args.timeout)
        runner_seconds = time.monotonic() - started
        write_json(output / "runner-timing.json", {"seconds": runner_seconds,
            "image_sha256": sha256(row["image"]), "weight_sha256": sha256(args.weight)})
        if args.stage == "runner":
            return
    timing_path = output / "runner-timing.json"
    if timing_path.exists():
        timing = json.loads(timing_path.read_text())
        if timing["image_sha256"] != sha256(row["image"]) or timing["weight_sha256"] != sha256(args.weight):
            raise ValueError("Prepared image or checkpoint changed between validation stages")
        runner_seconds = timing["seconds"]
    manifest = json.loads((output / "runner/seg_manifest.json").read_text())
    summary = json.loads((output / "runner/segmentation_summary.json").read_text())
    if summary["inference_options"] != {"batch_size": args.batch_size, "force_cpu": not args.gpu,
            "volume_postprocessing": not args.no_postprocessing, "tqdm_disable": True}:
        raise ValueError("Runner inference options disagree with the direct validation")
    prediction = manifest["samples"][row["patient_id"]]["primary_mask"]
    direct_path = output / "direct.nii.gz"
    direct_command = [sys.executable, str(Path(__file__).resolve()), "direct", "--image", row["image"],
        "--weight", args.weight, "--output", str(direct_path), "--threads", str(args.threads),
        "--batch-size", str(args.batch_size)]
    if args.gpu:
        direct_command.append("--gpu")
    if args.no_postprocessing:
        direct_command.append("--no-postprocessing")
    direct_seconds = None
    if args.stage != "metrics":
        started = time.monotonic()
        with (output / "direct.log").open("w") as log:
            subprocess.run(direct_command, env=environment, stdout=log, stderr=subprocess.STDOUT,
                           check=True, timeout=args.timeout)
        direct_seconds = time.monotonic() - started
        write_json(output / "direct-timing.json", {"seconds": direct_seconds})
    elif (output / "direct-timing.json").exists():
        direct_seconds = json.loads((output / "direct-timing.json").read_text())["seconds"]
    runner_image = sitk.ReadImage(prediction)
    direct_image = sitk.ReadImage(str(direct_path))
    a, b = sitk.GetArrayFromImage(runner_image), sitk.GetArrayFromImage(direct_image)
    if not all(getattr(runner_image, method)() == getattr(direct_image, method)()
               for method in ("GetSize", "GetSpacing", "GetOrigin", "GetDirection")):
        raise ValueError("Direct/runner output geometry differs")
    different = int(np.count_nonzero(a != b))
    metrics = segmentation_metrics(prediction, row["reference"], label_map=LABEL_MAP,
        absent_reference="missing", hd95="max_directed", aggregate="complete")
    independent = independent_metrics(prediction, row["reference"])
    differences = {metric + "_" + name: abs(value - metrics[metric + "_" + name])
                   for name, measurements in independent.items() for metric, value in measurements.items()}
    independent_pass = all(value <= (1e-12 if key.startswith("dice_") else 1e-3)
                           for key, value in differences.items())
    result = dict(row, prediction=prediction, direct_prediction=str(direct_path),
        parity_different_voxels=different, parity_pass=different == 0,
        runner_seconds=runner_seconds, direct_seconds=direct_seconds,
        metrics=metrics, independent_scipy_metrics=independent,
        independent_metric_differences=differences, independent_metric_pass=independent_pass,
        weight_sha256=sha256(args.weight), lungmask_commit=CODE_COMMIT,
        inference={"batch_size": args.batch_size, "force_cpu": not args.gpu,
                   "volume_postprocessing": not args.no_postprocessing},
        metric_convention={"hd95": "max of directed 95th percentiles; 6-neighbour voxel-centre surfaces in mm",
                           "patient_average": "unweighted left/right mean"})
    write_json(output / "result.json", result)
    print(json.dumps(result, indent=2))
    if different:
        raise ValueError("Independent direct LungMask parity failed")
    if not independent_pass:
        raise ValueError("Independent SciPy metric comparison failed")


def summarize(args):
    results = [json.loads(path.read_text()) for path in sorted(Path(args.output).glob("*/result.json"))]
    if not results:
        raise ValueError("No completed validation results")
    rows = []
    for result in results:
        row = {key: result[key] for key in ("patient_id", "site", "image", "reference", "prediction", "parity_different_voxels")}
        row.update(result["metrics"])
        rows.append(row)
    with (Path(args.output) / "measurements.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    expected = {row["patient_id"] for row in csv.DictReader(open(Path(__file__).with_name("lctsc-test-series.csv")))}
    complete = {row["patient_id"] for row in rows} == expected
    protocol = all(row["inference"]["volume_postprocessing"] for row in results)
    comparison = {"endpoint": "LCTSC mean per-patient bilateral Dice", "published": 0.94,
        "published_n": 24, "reproduced": sum(row["dice"] for row in rows) / len(rows),
        "reproduced_n": len(rows), "all_parity_pass": all(row["parity_pass"] for row in results),
        "all_independent_metrics_pass": all(row["independent_metric_pass"] for row in results),
        "exact_published_roster": complete, "default_postprocessing": protocol,
        "status": "full cohort replay; historical runtime not established" if complete and protocol
                  else "sample/custom protocol capability and parity check"}
    write_json(Path(args.output) / "published-vs-reproduced.json", comparison)
    print(json.dumps(comparison, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("--samples", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--patient", action="append")
    p.add_argument("--roi-map", default='{"Lung_R":1,"Lung_L":2}')
    p = sub.add_parser("bundle")
    p.add_argument("--weight", required=True)
    p.add_argument("--models", required=True)
    p = sub.add_parser("fetch")
    p.add_argument("--series", default=str(Path(__file__).with_name("lctsc-test-series.csv")))
    p.add_argument("--patient", required=True)
    p.add_argument("--output", required=True)
    p = sub.add_parser("direct")
    p.add_argument("--image", required=True)
    p.add_argument("--weight", required=True)
    p.add_argument("--output", required=True)
    p = sub.add_parser("validate")
    p.add_argument("--cases", required=True)
    p.add_argument("--patient", required=True)
    p.add_argument("--weight", required=True)
    p.add_argument("--models", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--timeout", type=int, default=850)
    p.add_argument("--stage", choices=("all", "runner", "direct", "metrics"), default="all",
                   help="Separate bounded runner/direct commands on slow CPUs; direct requires the runner output")
    p = sub.add_parser("summarize")
    p.add_argument("--output", required=True)
    for command in ("direct", "validate"):
        p = sub.choices[command]
        p.add_argument("--threads", type=int, default=2)
        p.add_argument("--batch-size", type=int, default=4)
        p.add_argument("--gpu", action="store_true")
        p.add_argument("--no-postprocessing", action="store_true")
    args = parser.parse_args()
    globals()[args.command](args)


if __name__ == "__main__":
    main()
