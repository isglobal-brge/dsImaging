#!/usr/bin/env python3
"""Administrator-only IBSI and RIDER controls. All patient outputs stay at a site.

This CLI prepares ordinary image/mask collections and private feature tables. It
does not install a study registry, release patient rows, or replace DSI analysis.
Dependencies: the prepared dsImaging radiomics environment, plus pydicom.
"""
import argparse
import copy
import csv
import datetime as dt
import hashlib
import io
import json
import logging
import math
import os
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET
import zipfile

import numpy as np
import pandas as pd
import pydicom
import radiomics
from radiomics import featureextractor
import SimpleITK as sitk
import yaml

INST = Path(__file__).resolve().parents[2]
NS = {"s": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
IBSI_HASHES = {
    "phantom.nii.gz": "83773ac2a288aa93cf819a98eaf301c18d35d5876182ec9c18733184e2b7a83a",
    "mask.nii.gz": "3032d340944b577b83bc559ea7ae9a6034b84633a840eff39570ec17aa1d6281",
    "IBSI-1-submission-table.xlsx": "3af20577b580f2161bd546e147338ff226abb1676488e2906f2ce908b7985710",
}


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def versions():
    return {"python": sys.version.split()[0], "pyradiomics": radiomics.__version__,
            "SimpleITK": sitk.Version_VersionString(), "numpy": np.__version__,
            "pydicom": pydicom.__version__, "pandas": pd.__version__}


def extract(parameters, image, mask):
    extractor = featureextractor.RadiomicsFeatureExtractor(copy.deepcopy(parameters))
    values = extractor.execute(image, mask)
    result = {k: float(v) for k, v in values.items() if not k.startswith("diagnostics_")}
    if not all(math.isfinite(v) for v in result.values()):
        raise ValueError("A radiomics feature is not finite")
    return result


def worker_parity(parameters, image_path, mask_path, sample_id, out):
    """Run the actual sealed-profile dsImaging extraction worker independently."""
    out.mkdir(parents=True, exist_ok=True)
    document = {"schema_version": 1, "pyradiomics": parameters, "selected_features": []}
    effective = out / "effective.json"
    effective.write_text(json.dumps(document, sort_keys=True, separators=(",", ":")))
    digest = sha256(effective)
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1",
               DSHPC_CFG_SETTINGS_SHA256=digest, PYTHONPATH=str(INST / "python"))
    command = [sys.executable, str(INST / "python/dsimaging_extract.py"),
               "--input", str(out), "--output", str(out), "--settings", str(effective),
               "--image", str(image_path), "--mask", str(mask_path), "--sample-id", sample_id]
    completed = subprocess.run(command, env=env, text=True, capture_output=True, timeout=600)
    (out / "worker.log").write_text(completed.stdout + completed.stderr)
    if completed.returncode:
        raise RuntimeError(f"dsImaging extraction failed; see {out / 'worker.log'}")
    actual = pd.read_parquet(out / "radiomics.parquet").iloc[0].to_dict()
    actual.pop("sample_id")
    reference = extract(parameters, str(image_path), str(mask_path))
    if actual.keys() != reference.keys():
        raise AssertionError("Worker and direct PyRadiomics schemas differ")
    for key in reference:
        np.testing.assert_allclose(actual[key], reference[key], atol=1e-12, rtol=1e-12,
                                   err_msg=key)
    return reference, {"features": len(reference), "max_absolute_error": max(
        abs(actual[key] - reference[key]) for key in reference),
        "rtol": 1e-12, "atol": 1e-12, "effective_settings_sha256": digest}


def read_benchmark(workbook):
    """Read published cells, not Excel's cached formulas, without an Excel engine."""
    with zipfile.ZipFile(workbook) as archive:
        strings = ["".join(si.itertext()) for si in ET.fromstring(
            archive.read("xl/sharedStrings.xml")).findall("s:si", NS)]
        sheet = ET.fromstring(archive.read("xl/worksheets/sheet1.xml"))
    result = []
    for row in sheet.findall(".//s:row", NS)[1:]:
        cells = {}
        for cell in row.findall("s:c", NS):
            value = cell.find("s:v", NS)
            if value is not None and value.text is not None:
                col = "".join(x for x in cell.attrib["r"] if x.isalpha())
                cells[col] = strings[int(value.text)] if cell.attrib.get("t") == "s" else value.text
        if "J" in cells:
            result.append({"ibsi_tag": cells["J"], "family": cells["B"],
                           "feature": cells["C"], "consensus": cells["D"],
                           "reference": float(cells["E"]) if "E" in cells else None,
                           "published_tolerance": float(cells["F"]) if "F" in cells else None})
    return result


def workbook_difference(reference, actual):
    """IBSI workbook H: abs(ROUNDDOWN(E-G, 3-(1+INT(LOG10(abs(E)))))).

    Excel ROUNDDOWN truncates toward zero. E==0 has a separate zero-decimal rule.
    In particular a zero published tolerance does NOT mean raw float equality.
    """
    decimals = 0 if reference == 0 else 2 - math.floor(math.log10(abs(reference)))
    scale = 10.0 ** decimals
    return abs(math.trunc((reference - actual) * scale) / scale)


SHAPE = {
    "Volume (mesh)": "MeshVolume", "Volume (voxel counting)": "VoxelVolume",
    "Surface area (mesh)": "SurfaceArea", "Surface to volume ratio": "SurfaceVolumeRatio",
    "Compactness 1": "Compactness1", "Compactness 2": "Compactness2",
    "Spherical disproportion": "SphericalDisproportion", "Sphericity": "Sphericity",
    "Maximum 3D diameter": "Maximum3DDiameter", "Major axis length": "MajorAxisLength",
    "Minor axis length": "MinorAxisLength", "Least axis length": "LeastAxisLength",
    "Elongation": "Elongation", "Flatness": "Flatness",
}
FIRSTORDER = {
    "Mean": "Mean", "Variance": "Variance", "Skewness": "Skewness",
    "(Excess) kurtosis": "Kurtosis", "Median": "Median", "Minimum": "Minimum",
    "10th percentile": "10Percentile", "90th percentile": "90Percentile", "Maximum": "Maximum",
    "Interquartile range": "InterquartileRange", "Range": "Range",
    "Mean absolute deviation": "MeanAbsoluteDeviation", "Robust mean absolute deviation": "RobustMeanAbsoluteDeviation",
    "Energy": "Energy", "Root mean square": "RootMeanSquared", "Entropy": "Entropy", "Uniformity": "Uniformity",
}
GLCM = {
    "Joint maximum": "MaximumProbability", "Joint average": "JointAverage", "Joint variance": "SumSquares",
    "Joint entropy": "JointEntropy", "Difference average": "DifferenceAverage",
    "Difference variance": "DifferenceVariance", "Difference entropy": "DifferenceEntropy",
    "Sum average": "SumAverage", "Sum variance": "ClusterTendency", "Sum entropy": "SumEntropy",
    "Angular second moment": "JointEnergy", "Contrast": "Contrast", "Dissimilarity": "DifferenceAverage",
    "Inverse difference": "Id", "Normalised inverse difference": "Idn",
    "Inverse difference moment": "Idm", "Normalised inverse difference moment": "Idmn",
    "Inverse variance": "InverseVariance", "Correlation": "Correlation", "Autocorrelation": "Autocorrelation",
    "Cluster tendency": "ClusterTendency", "Cluster shade": "ClusterShade", "Cluster prominence": "ClusterProminence",
    "Information correlation 1": "Imc1", "Information correlation 2": "Imc2",
}
GLRLM = {
    "Short runs emphasis": "ShortRunEmphasis", "Long runs emphasis": "LongRunEmphasis",
    "Low grey level run emphasis": "LowGrayLevelRunEmphasis", "High grey level run emphasis": "HighGrayLevelRunEmphasis",
    "Short run low grey level emphasis": "ShortRunLowGrayLevelEmphasis",
    "Short run high grey level emphasis": "ShortRunHighGrayLevelEmphasis",
    "Long run low grey level emphasis": "LongRunLowGrayLevelEmphasis",
    "Long run high grey level emphasis": "LongRunHighGrayLevelEmphasis",
    "Grey level non-uniformity": "GrayLevelNonUniformity",
    "Normalised grey level non-uniformity": "GrayLevelNonUniformityNormalized",
    "Run length non-uniformity": "RunLengthNonUniformity", "Normalised run length non-uniformity": "RunLengthNonUniformityNormalized",
    "Run percentage": "RunPercentage", "Grey level variance": "GrayLevelVariance",
    "Run length variance": "RunVariance", "Run entropy": "RunEntropy",
}
GLSZM = {
    "Small zone emphasis": "SmallAreaEmphasis", "Large zone emphasis": "LargeAreaEmphasis",
    "Low grey level emphasis": "LowGrayLevelZoneEmphasis", "High grey level emphasis": "HighGrayLevelZoneEmphasis",
    "Low grey level zone emphasis": "LowGrayLevelZoneEmphasis", "High grey level zone emphasis": "HighGrayLevelZoneEmphasis",
    "Small zone low grey level emphasis": "SmallAreaLowGrayLevelEmphasis",
    "Small zone high grey level emphasis": "SmallAreaHighGrayLevelEmphasis",
    "Large zone low grey level emphasis": "LargeAreaLowGrayLevelEmphasis",
    "Large zone high grey level emphasis": "LargeAreaHighGrayLevelEmphasis",
    "Grey level non-uniformity": "GrayLevelNonUniformity",
    "Normalised grey level non-uniformity": "GrayLevelNonUniformityNormalized",
    "Zone size non-uniformity": "SizeZoneNonUniformity", "Normalised zone size non-uniformity": "SizeZoneNonUniformityNormalized",
    "Zone percentage": "ZonePercentage", "Grey level variance": "GrayLevelVariance",
    "Zone size variance": "ZoneVariance", "Zone size entropy": "ZoneEntropy",
}
GLDM = {
    "Low dependence emphasis": "SmallDependenceEmphasis", "High dependence emphasis": "LargeDependenceEmphasis",
    "Low grey level count emphasis": "LowGrayLevelEmphasis", "High grey level count emphasis": "HighGrayLevelEmphasis",
    "Low dependence low grey level emphasis": "SmallDependenceLowGrayLevelEmphasis",
    "Low dependence high grey level emphasis": "SmallDependenceHighGrayLevelEmphasis",
    "High dependence low grey level emphasis": "LargeDependenceLowGrayLevelEmphasis",
    "High dependence high grey level emphasis": "LargeDependenceHighGrayLevelEmphasis",
    "Grey level non-uniformity": "GrayLevelNonUniformity", "Dependence count non-uniformity": "DependenceNonUniformity",
    "Normalised dependence count non-uniformity": "DependenceNonUniformityNormalized",
    "Grey level variance": "GrayLevelVariance", "Dependence count variance": "DependenceVariance",
    "Dependence count entropy": "DependenceEntropy",
}


def benchmark_mapping(row):
    family, feature = row["family"], row["feature"]
    if family == "Morphology":
        return "3D_avg", "shape", SHAPE.get(feature)
    if family in ("Statistics", "Intensity histogram"):
        return "3D_avg", "firstorder", FIRSTORDER.get(feature)
    if family.startswith("Co-occurrence"):
        cls, names = "glcm", GLCM
    elif family.startswith("Run length"):
        cls, names = "glrlm", GLRLM
    elif family.startswith("Size zone"):
        cls, names = "glszm", GLSZM
    elif family.startswith("Neighbourhood grey tone"):
        cls, names = "ngtdm", {v: v for v in ("Coarseness", "Contrast", "Busyness", "Complexity", "Strength")}
    elif family.startswith("Neighbouring grey level"):
        cls, names = "gldm", GLDM
    else:
        return None, None, None
    if "2.5D" in family:
        cfg = "2_5D_merged" if "merged" in family and "direction-merged" not in family else "2_5D_avg"
    elif "3D" in family:
        cfg = "3D_merged" if "merged" in family else "3D_avg"
    else:
        cfg = "2D_merged" if "merged" in family else "2D_avg"
    return cfg, cls, names.get(feature)


def ibsi(args):
    source, output = Path(args.source), Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    hashes = {name: sha256(source / name) for name in IBSI_HASHES}
    if hashes != IBSI_HASHES:
        raise ValueError("IBSI reference bytes differ from pinned manifest")
    parameters = yaml.safe_load((INST / "profiles/ibsi_digital_phantom_v1.yaml").read_text())
    image_path, mask_path = source / "phantom.nii.gz", source / "mask.nii.gz"
    image, mask = sitk.ReadImage(str(image_path)), sitk.ReadImage(str(mask_path))
    assert image.GetSize() == (5, 4, 4) and image.GetSpacing() == (2., 2., 2.)
    assert int(np.count_nonzero(sitk.GetArrayFromImage(mask))) == 74
    results, parity = {}, {}
    for config in ("3D_avg", "3D_merged", "2_5D_avg", "2_5D_merged"):
        settings = copy.deepcopy(parameters)
        settings["setting"]["force2D"] = config.startswith("2_5D")
        settings["setting"]["weightingNorm"] = "no_weighting" if config.endswith("merged") else None
        results[config], parity[config] = worker_parity(settings, image_path, mask_path,
                                                       "ibsi-digital-phantom", output / config)
    # Native deprecated-but-supported shape features must be explicitly requested.
    shape_params = copy.deepcopy(parameters)
    shape_params["featureClass"] = {"shape": list(SHAPE.values())}
    results["3D_avg"].update(extract(shape_params, image, mask))
    # IBSI 2D modes average independent per-slice feature values. force2D on a
    # volume alone instead pools slice matrices (2.5D); never conflate these.
    for config in ("2D_avg", "2D_merged"):
        settings = copy.deepcopy(parameters)
        settings["setting"].update(force2D=True, weightingNorm=(
            "no_weighting" if config.endswith("merged") else None))
        settings["featureClass"].pop("shape")
        per_slice = []
        for z in range(image.GetSize()[2]):
            # Keep singleton z axis so force2Ddimension=0 remains NumPy z.
            # One slice's ROI fills its image. PyRadiomics requires background;
            # zero-padding outside the ROI changes no voxel or neighbour in it.
            slice_image = sitk.ConstantPad(image[:, :, z:z+1], [1, 1, 0], [1, 1, 0], 0)
            slice_mask = sitk.ConstantPad(mask[:, :, z:z+1], [1, 1, 0], [1, 1, 0], 0)
            per_slice.append(extract(settings, slice_image, slice_mask))
        results[config] = {key: float(np.mean([row[key] for row in per_slice])) for key in per_slice[0]}
    rows = read_benchmark(source / "IBSI-1-submission-table.xlsx")
    for row in rows:
        config, cls, name = benchmark_mapping(row)
        key = f"original_{cls}_{name}" if name else None
        row.update(configuration=config, pyradiomics_feature=key, conversion="identity",
                   actual=None, absolute_error=None, workbook_difference=None, status="excluded", reason="")
        if row["reference"] is None:
            row["reason"] = "No standardized reference value"
        elif not name:
            row["reason"] = "No matching implemented PyRadiomics feature definition"
        elif key not in results[config]:
            raise ValueError(f"Mapped feature unavailable: {key}")
        else:
            actual = results[config][key]
            if name == "Kurtosis":
                actual -= 3
                row["conversion"] = "PyRadiomics Kurtosis - 3 = IBSI excess kurtosis"
            if row["family"] == "Intensity histogram" and name not in ("Entropy", "Uniformity"):
                row["conversion"] += "; raw intensities equal discrete bins in this phantom only"
            if row["feature"] in ("Sum variance", "Dissimilarity"):
                row["conversion"] += "; symmetric-GLCM algebraic equivalence"
            difference = workbook_difference(row["reference"], actual)
            row.update(actual=actual, absolute_error=abs(actual - row["reference"]),
                       workbook_difference=difference,
                       status="pass" if difference <= row["published_tolerance"] else "fail")
            if name in ("MajorAxisLength", "MinorAxisLength", "LeastAxisLength"):
                row["reason"] = "Native PyRadiomics covariance divides by N; sample-covariance length equals native*sqrt(N/(N-1)); no correction applied"
    pd.DataFrame(rows).to_csv(output / "ibsi_benchmark.csv", index=False)
    groups = pd.DataFrame(rows).groupby(["family", "status"]).size().unstack(fill_value=0)
    groups.to_csv(output / "ibsi_summary.csv")
    private = {"patient_id": "ibsi-digital-phantom", **results["3D_avg"]}
    pd.DataFrame([private]).to_csv(output / "ibsi_features_private.csv", index=False)
    write_json(output / "ibsi_run.json", {"versions": versions(), "input_sha256": hashes,
               "matching_rule": "Official workbook H/I: truncate difference at reference 3-significant-digit place; compare to F tolerance",
               "counts": pd.Series([r["status"] for r in rows]).value_counts().to_dict(),
               "worker_direct_parity": parity,
               "excluded_clinical_configurations": "A--E require the separate clinical phantom and preprocessing parity; not tested"})
    print(json.dumps({"IBSI": pd.Series([r["status"] for r in rows]).value_counts().to_dict()}))


def dicoms(path):
    path = Path(path)
    if path.is_dir():
        candidates = sorted(path.rglob("*"))
        return [pydicom.dcmread(str(p)) for p in candidates if p.is_file() and p.suffix.lower() == ".dcm"]
    with zipfile.ZipFile(path) as archive:
        return [pydicom.dcmread(io.BytesIO(archive.read(name))) for name in sorted(archive.namelist())
                if name.lower().endswith(".dcm")]


def convert_ct_seg(ct_path, seg_path, output, patient_id, segment_number=1,
                   tolerance=0.001, allow_frame_uid_mismatch=False):
    """Strict SOP-based pixel placement; explicit audited exception for UID mismatch.

    The exception permits a differing FrameOfReferenceUID only after validating
    source series, study, patient, each SOP reference, and all physical geometry.
    No registration, interpolation, UID rewriting, or guessed slice matching.
    """
    output.mkdir(parents=True, exist_ok=True)
    ct, segments = dicoms(ct_path), dicoms(seg_path)
    if not ct or any(ds.Modality != "CT" for ds in ct) or len(segments) != 1:
        raise ValueError("Require one CT series and one SEG instance")
    seg = segments[0]
    if seg.Modality != "SEG" or seg.SegmentationType != "BINARY":
        raise ValueError("Only explicit binary DICOM SEG is supported by this fixture converter")
    first = ct[0]
    for tag in ("PatientID", "StudyInstanceUID", "SeriesInstanceUID", "FrameOfReferenceUID"):
        if len({str(getattr(ds, tag)) for ds in ct}) != 1:
            raise ValueError(f"Mixed CT {tag}")
    if str(first.PatientID) != patient_id or str(seg.PatientID) != patient_id:
        raise ValueError("Patient identity mismatch")
    if str(seg.StudyInstanceUID) != str(first.StudyInstanceUID):
        raise ValueError("CT/SEG study mismatch")
    references = {str(item.SeriesInstanceUID) for item in seg.ReferencedSeriesSequence}
    if references != {str(first.SeriesInstanceUID)}:
        raise ValueError("SEG does not explicitly reference exactly this CT series")
    iop = np.asarray(first.ImageOrientationPatient, float)
    normal = np.cross(iop[:3], iop[3:])
    if not np.allclose(np.dot(iop[:3], iop[3:]), 0, atol=1e-6) or not np.allclose(np.linalg.norm(normal), 1, atol=1e-6):
        raise ValueError("Invalid image orientation")
    ct.sort(key=lambda ds: np.dot(np.asarray(ds.ImagePositionPatient, float), normal))
    origin = np.asarray(ct[0].ImagePositionPatient, float)
    positions = np.array([np.asarray(ds.ImagePositionPatient, float) for ds in ct])
    projected = positions @ normal
    steps = np.diff(projected)
    if not len(steps) or not np.all(steps > 0) or not np.allclose(steps, steps[0], atol=tolerance, rtol=0):
        raise ValueError("Missing, duplicate, or nonuniform CT slices")
    if not np.allclose(positions, origin + np.outer(projected - projected[0], normal), atol=tolerance, rtol=0):
        raise ValueError("Tilted CT stack requires a separate reviewed conversion")
    spacing = np.asarray(ct[0].PixelSpacing, float)
    by_sop = {str(ds.SOPInstanceUID): i for i, ds in enumerate(ct)}
    if len(by_sop) != len(ct):
        raise ValueError("Duplicate CT SOP UID")
    for ds in ct:
        if (int(ds.Rows), int(ds.Columns)) != (int(first.Rows), int(first.Columns)):
            raise ValueError("CT dimensions differ")
        if not np.allclose(ds.ImageOrientationPatient, iop, atol=1e-6, rtol=0):
            raise ValueError("CT orientations differ")
        if not np.allclose(ds.PixelSpacing, spacing, atol=tolerance, rtol=0):
            raise ValueError("CT pixel spacings differ")
    planes = [ds.pixel_array.astype(np.float32) * float(ds.get("RescaleSlope", 1)) +
              float(ds.get("RescaleIntercept", 0)) for ds in ct]
    pixels = np.stack(planes)
    labels = np.zeros(pixels.shape, np.uint8)
    shared = seg.SharedFunctionalGroupsSequence[0]
    seg_pixels = seg.pixel_array
    if seg_pixels.ndim == 2:
        seg_pixels = seg_pixels[None]
    if len(seg_pixels) != int(seg.NumberOfFrames) or len(seg.PerFrameFunctionalGroupsSequence) != len(seg_pixels):
        raise ValueError("SEG frame count mismatch")
    mismatched_uid = str(seg.FrameOfReferenceUID) != str(first.FrameOfReferenceUID)
    if mismatched_uid and not allow_frame_uid_mismatch:
        raise ValueError("CT/SEG FrameOfReferenceUID mismatch; reviewed explicit exception required")
    placed, max_position_error, max_spacing_error = set(), 0., 0.
    for frame, plane in zip(seg.PerFrameFunctionalGroupsSequence, seg_pixels):
        if int(frame.SegmentIdentificationSequence[0].ReferencedSegmentNumber) != segment_number:
            continue
        sources = [str(item.ReferencedSOPInstanceUID) for deriv in frame.DerivationImageSequence
                   for item in deriv.SourceImageSequence]
        if len(sources) != 1 or sources[0] not in by_sop:
            raise ValueError("SEG frame must reference one available CT SOP")
        index = by_sop[sources[0]]
        if index in placed:
            raise ValueError("Duplicate segment frame for a CT SOP")
        placed.add(index)
        orientation = frame.get("PlaneOrientationSequence", shared.PlaneOrientationSequence)[0].ImageOrientationPatient
        measures = frame.get("PixelMeasuresSequence", shared.PixelMeasuresSequence)[0]
        position = np.asarray(frame.PlanePositionSequence[0].ImagePositionPatient, float)
        position_error = float(np.max(np.abs(position - positions[index])))
        spacing_error = float(np.max(np.abs(np.asarray(measures.PixelSpacing, float) - spacing)))
        max_position_error = max(max_position_error, position_error)
        max_spacing_error = max(max_spacing_error, spacing_error)
        if not np.allclose(orientation, iop, atol=1e-6, rtol=0) or position_error > tolerance or spacing_error > tolerance:
            raise ValueError("Referenced SEG frame fails physical geometry validation")
        if plane.shape != pixels.shape[1:] or not np.all(np.isin(plane, (0, 1))):
            raise ValueError("Invalid SEG pixel plane")
        labels[index] = plane
    if not placed or not np.any(labels):
        raise ValueError("Selected segment is empty or absent")
    image = sitk.GetImageFromArray(pixels)
    image.SetSpacing((float(spacing[1]), float(spacing[0]), float(steps[0])))
    image.SetOrigin(tuple(origin))
    image.SetDirection(tuple(np.column_stack((iop[:3], iop[3:], normal)).ravel()))
    mask = sitk.GetImageFromArray(labels)
    mask.CopyInformation(image)
    image_path, mask_path = output / "image.nii.gz", output / "mask.nii.gz"
    sitk.WriteImage(image, str(image_path)); sitk.WriteImage(mask, str(mask_path))
    audit = {"patient_id": patient_id, "ct_slices": len(ct), "seg_frames_used": len(placed),
             "foreground_voxels": int(np.count_nonzero(labels)), "image_spacing_mm": list(image.GetSpacing()),
             "max_seg_ct_position_error_mm": max_position_error, "max_pixel_spacing_error_mm": max_spacing_error,
             "geometry_tolerance_mm": tolerance, "source_ct_series_uid": str(first.SeriesInstanceUID),
             "source_seg_series_uid": str(seg.SeriesInstanceUID), "source_ct_frame_uid": str(first.FrameOfReferenceUID),
             "source_seg_frame_uid": str(seg.FrameOfReferenceUID), "frame_uid_mismatch": mismatched_uid,
             "frame_uid_policy": "allow only with explicit SOP references and validated physical geometry" if allow_frame_uid_mismatch else "require equality",
             "kernel": str(first.get("ConvolutionKernel", "")), "slice_thickness_mm": float(first.SliceThickness),
             "acquisition_time": str(first.get("AcquisitionTime", "")), "series_number": int(first.SeriesNumber),
             "acquisition_date": str(first.get("AcquisitionDate", first.get("StudyDate", ""))),
             "segment_number": segment_number, "segment_label": str(next(s for s in seg.SegmentSequence if int(s.SegmentNumber) == segment_number).SegmentLabel),
             "image_sha256": sha256(image_path), "mask_sha256": sha256(mask_path),
             "source_ct_sha256": sha256(ct_path) if Path(ct_path).is_file() else None,
             "source_seg_sha256": sha256(seg_path) if Path(seg_path).is_file() else None}
    write_json(output / "conversion.json", audit)
    return image_path, mask_path, audit


def paired_statistics(x, y):
    """Lin CCC (population-moment plug-in) and two-way absolute ICC(A,1)."""
    x, y = np.asarray(x, float), np.asarray(y, float)
    keep = np.isfinite(x) & np.isfinite(y)
    x, y = x[keep], y[keep]
    n = len(x)
    answer = {"n_pairs": n, "ccc": None, "icc_a1": None, "mean_difference": None,
              "sd_difference": None, "repeatability_coefficient": None, "status": "insufficient_pairs"}
    if n < 2:
        return answer
    mean_x, mean_y = x.mean(), y.mean()
    vx, vy = np.mean((x - mean_x)**2), np.mean((y - mean_y)**2)
    covariance = np.mean((x - mean_x) * (y - mean_y))
    denominator = vx + vy + (mean_x - mean_y)**2
    z = np.column_stack((x, y))
    grand, row, col = z.mean(), z.mean(axis=1), z.mean(axis=0)
    msr = 2 * np.sum((row - grand)**2) / (n - 1)
    msc = n * np.sum((col - grand)**2)  # k-1=1
    mse = np.sum((z - row[:, None] - col[None, :] + grand)**2) / (n - 1)
    icc_denominator = msr + mse + 2 * (msc - mse) / n
    diff = y - x
    answer.update(ccc=float(2 * covariance / denominator) if denominator > 0 else None,
                  icc_a1=float((msr - mse) / icc_denominator) if icc_denominator != 0 else None,
                  mean_difference=float(diff.mean()), sd_difference=float(diff.std(ddof=1)),
                  repeatability_coefficient=float(1.96 * diff.std(ddof=1)),
                  status="estimated" if denominator > 0 and icc_denominator != 0 else "degenerate")
    return answer


def repeatability(table, output):
    if table.patient_id.isna().any() or table.patient_id.duplicated().any():
        raise ValueError("Repeatability requires one unique row per patient")
    features = [col[len("test_"):] for col in table if col.startswith("test_")]
    rows = []
    for feature in features:
        retest = "retest_" + feature
        if retest not in table:
            raise ValueError(f"Missing {retest}")
        rows.append({"feature": feature, **paired_statistics(table["test_" + feature], table[retest])})
    pd.DataFrame(rows).to_csv(output / "rider_repeatability.csv", index=False)
    write_json(output / "repeatability_definition.json", {
        "pairing": "One unique patient row; matched reconstruction and segmentation protocol; test/retest order from manifest",
        "ccc": "2*cov_n(x,y)/(var_n(x)+var_n(y)+(mean(x)-mean(y))^2); all moments divide by n",
        "icc_a1": "(MS_subject-MS_error)/(MS_subject+(k-1)*MS_error+k*(MS_session-MS_error)/n), k=2; two-way absolute agreement, single measurement",
        "repeatability_coefficient": "1.96*sample_sd(retest-test), no assumption that systematic bias is zero",
        "missingness": "feature-wise complete pairs, n_pairs reported; no imputation",
        "minimum_mathematical_n": 2, "disclosure": "This is an administrator report; analyst output must pass dsBase gates",
        "published_comparator": "Balagurunathan 2014: 66/219 CCC>=0.90. Different features and current masks; not an exact replication denominator."})
    return rows


def rider(args):
    output = Path(args.output); output.mkdir(parents=True, exist_ok=True)
    profile = Path(args.profile) if args.profile else INST / "profiles/rider_native_ct_v1.yaml"
    parameters = yaml.safe_load(profile.read_text())
    manifest_path = Path(args.manifest).resolve()
    roster = pd.read_csv(manifest_path, dtype={"patient_id": str, "site": str})
    if roster.patient_id.isna().any() or roster.patient_id.duplicated().any():
        raise ValueError("Manifest requires one unique patient_id per pair")
    rows, scans, audits, parities = [], [], [], []
    for record in roster.to_dict("records"):
        patient_id = record["patient_id"]
        if Path(patient_id).name != patient_id or patient_id in (".", ".."):
            raise ValueError("Unsafe patient identifier for fixture path")
        row = {"patient_id": patient_id, "site": record.get("site", "unspecified")}
        pair_audits = []
        for phase in ("test", "retest"):
            def source(name):
                path = Path(record[phase + "_" + name])
                return path if path.is_absolute() else manifest_path.parent / path
            destination = output / "images" / patient_id / phase
            image, mask, audit = convert_ct_seg(source("ct"), source("seg"), destination, patient_id,
                segment_number=int(record.get(phase + "_segment", args.segment)),
                tolerance=args.geometry_tolerance, allow_frame_uid_mismatch=args.allow_frame_uid_mismatch)
            audit["phase"] = phase
            if args.worker_parity:
                features, parity = worker_parity(parameters, image, mask, patient_id, destination / "worker")
                parities.append({"patient_id": patient_id, "phase": phase, **parity})
            else:
                features = extract(parameters, str(image), str(mask))
            row.update({phase + "_" + name: value for name, value in features.items()})
            scans.append({"patient_id": patient_id, "site": row["site"], "phase": phase,
                          "image": str(image.resolve()), "mask": str(mask.resolve())})
            pair_audits.append(audit); audits.append(audit)
        if pair_audits[0]["kernel"] != pair_audits[1]["kernel"] or not math.isclose(
            pair_audits[0]["slice_thickness_mm"], pair_audits[1]["slice_thickness_mm"]):
            raise ValueError("Mismatched paired reconstruction; use a declared sensitivity analysis")
        if args.max_interval_minutes:
            stamps = [dt.datetime.strptime(a["acquisition_date"] +
                a["acquisition_time"].split(".")[0].ljust(6, "0"), "%Y%m%d%H%M%S") for a in pair_audits]
            interval = (stamps[1] - stamps[0]).total_seconds() / 60
            if not 0 < interval <= args.max_interval_minutes:
                raise ValueError("Pair is not an ordered short-interval repeat; inspect original acquisition dates/times")
            row["interval_minutes"] = interval
        row["slice_thickness_mm"] = pair_audits[0]["slice_thickness_mm"]
        row["kernel"] = pair_audits[0]["kernel"]
        rows.append(row)
    table = pd.DataFrame(rows)
    table.to_csv(output / "rider_pairs_private.csv", index=False)
    table.to_parquet(output / "rider_pairs_private.parquet", index=False)
    pd.DataFrame(scans).to_csv(output / "rider_images_private.csv", index=False)
    results = repeatability(table, output)
    write_json(output / "rider_run.json", {"versions": versions(), "pairs": len(rows),
               "features": len(results), "profile_sha256": sha256(profile),
               "manifest_sha256": sha256(manifest_path), "conversion": audits,
               "worker_direct_parity": parities})
    print(json.dumps({"RIDER_pairs": len(rows), "features": len(results),
                      "estimable_features": sum(r["status"] == "estimated" for r in results)}))


def main():
    radiomics.logger.setLevel(logging.ERROR)
    sitk.ProcessObject.SetGlobalDefaultNumberOfThreads(int(os.environ.get("ITK_THREADS", "2")))
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    phantom = commands.add_parser("ibsi")
    phantom.add_argument("--source", required=True, help="Directory with pinned image, mask, workbook")
    phantom.add_argument("--output", required=True)
    paired = commands.add_parser("rider")
    paired.add_argument("--manifest", required=True, help="CSV: patient_id,site,test_ct,test_seg,retest_ct,retest_seg")
    paired.add_argument("--output", required=True)
    paired.add_argument("--profile", help="Any PyRadiomics parameter YAML, default rider_native_ct_v1")
    paired.add_argument("--segment", type=int, default=1)
    paired.add_argument("--geometry-tolerance", type=float, default=.001, help="Millimetres; logged")
    paired.add_argument("--allow-frame-uid-mismatch", action="store_true", help="Require SOP and physical-geometry proof despite differing FoR UIDs")
    paired.add_argument("--worker-parity", action="store_true")
    paired.add_argument("--max-interval-minutes", type=float, default=60., help="Verify acquisition order/interval; 0 disables for explicitly different repeatability designs")
    stats = commands.add_parser("repeatability")
    stats.add_argument("--pairs", required=True)
    stats.add_argument("--output", required=True)
    args = parser.parse_args()
    if args.command == "rider" and (not math.isfinite(args.geometry_tolerance) or args.geometry_tolerance <= 0 or
            not math.isfinite(args.max_interval_minutes) or args.max_interval_minutes < 0):
        parser.error("Require finite positive geometry tolerance and nonnegative maximum interval")
    if args.command == "ibsi":
        ibsi(args)
    elif args.command == "rider":
        rider(args)
    else:
        out = Path(args.output); out.mkdir(parents=True, exist_ok=True)
        repeatability(pd.read_csv(args.pairs), out)


if __name__ == "__main__":
    main()
