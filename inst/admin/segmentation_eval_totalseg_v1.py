#!/usr/bin/env python3
"""Administrator-only preparation/replay for Pediatric-CT-SEG and AMOS.

No case roster is registered with dsImaging. This script converts resources and
prepares capabilities; analyst operations remain ordinary client API calls.
"""
import argparse
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import urllib.request
import zipfile

INST = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(INST / "python"))

# Prediction IDs are from class_map['total'] at 951f07b (v1.5.7), NOT v2 IDs.
# AMOS references use release 7262581 dataset.json labels. Pediatric contours
# use independent bits below, preserving overlapping ROIs and missing organs.
STRUCTURES = {
    "spleen": (1, 1, ["Spleen"]),
    "kidney_right": (2, 2, ["Kidney Right"]),
    "kidney_left": (3, 3, ["Kidney Left"]),
    "gallbladder": (4, 4, ["Gallbladder", "Gall Bladder"]),
    "liver": (5, 6, ["Liver"]),
    "stomach": (6, 7, ["Stomach"]),
    "pancreas": (10, 10, ["Pancreas"]),
    "adrenal_gland_right": (11, 11, ["Rt Adrenal"]),
    "adrenal_gland_left": (12, 12, ["Lt Adrenal"]),
    "duodenum": (56, 13, ["Duodenum"]),
    "urinary_bladder": (104, 14, ["Urinary Bladder", "Bladder"]),
}
LABEL_MAP = {name: {"prediction": pred, "reference": ref}
             for name, (pred, ref, _) in STRUCTURES.items()}
PEDIATRIC_BITS = {name: 1 << index for index, name in enumerate(STRUCTURES)}
PEDIATRIC_LABEL_MAP = {name: {"prediction": pred, "reference_bit": PEDIATRIC_BITS[name]}
                       for name, (pred, _, _) in STRUCTURES.items()}


def write_json(path, data):
    def finite_values(value):
        if isinstance(value, dict):
            return {key: finite_values(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [finite_values(item) for item in value]
        return None if isinstance(value, float) and not math.isfinite(value) else value
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(finite_values(data), indent=2, allow_nan=False) + "\n")


def reference_standin(image, reference, output, bitset=False):
    """Explicit test double. No neural network runs and no accuracy is claimed."""
    import numpy as np
    import nibabel as nib
    from dsimaging_seg_totalseg_v1 import write_native_outputs
    ct, ref = nib.load(str(image)), nib.load(str(reference))
    if ct.shape != ref.shape or not np.allclose(ct.affine, ref.affine, rtol=0, atol=1e-4):
        raise ValueError("Reference and image geometry differ")
    original = np.asanyarray(ref.dataobj)
    prediction = np.zeros(original.shape, dtype=np.uint8)
    selections = {}
    for name, (pred, label, _) in STRUCTURES.items():
        selected = ((original.astype(np.uint16) & PEDIATRIC_BITS[name]) > 0
                    if bitset else original == label)
        selections[name] = selected
        prediction[selected] = pred
    primary, masks = write_native_outputs(image, nib.Nifti1Image(prediction, ct.affine),
        output, {pred: name for name, (pred, _, _) in STRUCTURES.items()})
    for name, (pred, label, _) in STRUCTURES.items():
        if not bitset and not np.array_equal(prediction == pred, original == label):
            raise AssertionError("Stand-in remapping differs: " + name)
    write_json(Path(output) / "STANDIN.json", {
        "evidence_label": "REFERENCE REMAPPING STAND-IN; NO TOTALSEGMENTATOR INFERENCE",
        "mapping": PEDIATRIC_LABEL_MAP if bitset else LABEL_MAP, "native_geometry_pass": True,
        "all_eleven_remappings_pass": not bitset,
        "bitset_reference": bitset,
        "standin_overlap_rule": "last STRUCTURES organ wins in single-label prediction" if bitset else "none",
        "present_reference_organs": [name for name, selected in selections.items() if np.any(selected)],
        "per_organ_masks": masks})
    return primary


def pediatric_case(patient, ct_zip, rt_zip, output, aliases=None, slice_tolerance_mm=0.01):
    import pydicom
    from segmentation_eval_lungmask import prepare_case
    with zipfile.ZipFile(rt_zip) as zipped:
        members = [n for n in zipped.namelist() if n.lower().endswith(".dcm")]
        if len(members) != 1:
            raise ValueError("Expected one RTSTRUCT")
        with zipped.open(members[0]) as source:
            rt = pydicom.dcmread(source)
    names = {str(r.ROIName) for r in rt.StructureSetROISequence}
    nonempty = {int(r.ReferencedROINumber) for r in rt.ROIContourSequence
                if len(getattr(r, "ContourSequence", [])) > 0}
    contoured_names = {str(r.ROIName) for r in rt.StructureSetROISequence if int(r.ROINumber) in nonempty}
    mapping, selected, missing = {}, {}, []
    for name, (_, label, defaults) in STRUCTURES.items():
        choices = (aliases or {}).get(name, defaults)
        if isinstance(choices, str):
            choices = [choices]
        matches = contoured_names.intersection(choices)
        if len(matches) > 1:
            raise ValueError("Ambiguous pediatric ROI aliases: " + name)
        if matches:
            roi = next(iter(matches))
            mapping[roi], selected[name] = PEDIATRIC_BITS[name], roi
        else:
            missing.append(name)
    row = prepare_case(patient, Path(ct_zip), Path(rt_zip), Path(output), mapping,
                       slice_tolerance_mm=slice_tolerance_mm, overlap="bitset")
    row["site"] = "pediatric"
    write_json(Path(output) / "organ-eligibility.json", {
        "reference_schema": "eleven-structure bitset; overlapping contours retained", "selected_roi_names": selected,
        "reference_bits": PEDIATRIC_BITS, "label_map": PEDIATRIC_LABEL_MAP,
        "missing_reference_organs": missing,
        "absent_reference_policy": "missing; never count an unannotated organ as a perfect empty mask",
        "available_rtstruct_roi_names": sorted(names)})
    return row


def sample(args):
    samples, output = Path(args.samples), Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    experiments = {"pediatric": {"records": []}, "center": {"records": []}, "people": {"records": []}}
    for case, site in (("0088", "center"), ("0259", "people")):
        source = samples / ("amos-" + case)
        image, mask = source / "imagesTr.nii.gz", source / "labelsTr.nii.gz"
        patient = "AMOS-" + case
        prediction = reference_standin(image, mask, output / patient)
        experiments[site]["records"].append(dict(patient_id=patient, sample_id=patient,
            image=str(image.resolve()), mask=str(mask.resolve()), prediction=prediction))
    patient = "Pediatric-CT-SEG-2D905107"
    aliases = json.loads(Path(args.roi_aliases).read_text()) if args.roi_aliases else None
    row = pediatric_case(patient, samples / (patient + "-CT.zip"),
        samples / (patient + "-RTSTRUCT.zip"), output / patient, aliases)
    prediction = reference_standin(row["image"], row["reference"], output / patient / "standin", bitset=True)
    experiments["pediatric"]["records"].append(dict(patient_id=patient, sample_id=patient,
        image=row["image"], mask=row["reference"], prediction=prediction))
    result = {"experiments": {"totalseg": experiments}, "label_map": LABEL_MAP,
              "pediatric_label_map": PEDIATRIC_LABEL_MAP,
              "evidence_label": "REAL DATA; reference remapping stand-in, no v1 inference"}
    write_json(output / "sample-index.json", result)
    print(json.dumps({"index": str((output / "sample-index.json").resolve()), "patients": 3,
                      "inference_performed": False}))


def bundle(args):
    from dsimaging_model_bundles import install_bundle
    recipe = json.loads((INST / "capabilities/totalsegmentator-v1-model.json").read_text())
    with tempfile.TemporaryDirectory() as sources:
        write_json(Path(sources) / "totalsegmentator_v1/total.json", recipe)
        result = install_bundle("totalsegmentator_v1", "total", root=args.models, sources=sources)
    print(json.dumps({k: result[k] for k in ("provider", "task", "manifest_sha256", "ready")}))


def prefetch(args):
    """Fetch exact capability/build artifacts; preparation itself remains offline."""
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    inventory = json.loads((INST / ("capabilities/locks/segmentation-totalseg-v1-" + args.variant + ".json")).read_text())
    build = json.loads((INST / "capabilities/locks/build.json").read_text())
    for package in build["packages"] + inventory["packages"]:
        artifact = package["artifacts"][0]
        target = output / artifact["filename"]
        def digest(path):
            value = hashlib.sha256()
            with path.open("rb") as stream:
                for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
                    value.update(block)
            return value.hexdigest()
        if target.is_file() and digest(target) == artifact["sha256"]:
            continue
        temporary = target.with_suffix(target.suffix + ".part")
        with urllib.request.urlopen(artifact["url"], timeout=90) as source, temporary.open("wb") as stream:
            for block in iter(lambda: source.read(8 * 1024 * 1024), b""):
                stream.write(block)
        if digest(temporary) != artifact["sha256"]:
            temporary.unlink()
            raise ValueError("Software artifact SHA256 mismatch: " + package["name"])
        temporary.replace(target)
    print(json.dumps({"software_artifacts_verified": True, "variant": args.variant}))


def prepare_pediatric(args):
    aliases = json.loads(Path(args.roi_aliases).read_text()) if args.roi_aliases else None
    row = pediatric_case(args.patient, args.ct_zip, args.rt_zip, args.output, aliases,
                         slice_tolerance_mm=args.slice_tolerance_mm)
    print(json.dumps(row))


def download_pediatric(args):
    roster = json.loads((INST / "admin/totalseg_v1_pediatric_roster.json").read_text())["cases"]
    if not 0 <= args.index < len(roster):
        raise ValueError("Pediatric index outside frozen 359-case roster")
    case = roster[args.index]
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    records = []
    for modality in ("ct", "rtstruct"):
        path = output / (case["patient_id"] + "-" + modality.upper() + ".zip")
        url = ("https://services.cancerimagingarchive.net/nbia-api/services/v1/getImage?SeriesInstanceUID="
               + case[modality + "_series_uid"])
        if not path.exists():
            temporary = path.with_suffix(".zip.part")
            with urllib.request.urlopen(url, timeout=90) as source, temporary.open("wb") as target:
                for block in iter(lambda: source.read(1024 * 1024), b""):
                    target.write(block)
            with zipfile.ZipFile(temporary) as zipped:
                if zipped.testzip() is not None:
                    raise ValueError("Downloaded DICOM ZIP has invalid CRC")
            temporary.replace(path)
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        records.append(dict(path=str(path), source_url=url, size=path.stat().st_size, sha256=digest.hexdigest()))
    write_json(output / (case["patient_id"] + "-download.json"), records)
    print(json.dumps({"downloaded_case_index": args.index, "series": len(records)}))


def extract_amos(args):
    path, output = Path(args.archive), Path(args.output)
    if path.stat().st_size != 24234336519:
        raise ValueError("AMOS archive size differs from Zenodo 7262581")
    digest = hashlib.md5()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != "67717b2a483ac0744c89c3016b7aaef7":
        raise ValueError("AMOS archive differs from published Zenodo MD5")
    import re
    output.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path) as zipped:
        for member in zipped.infolist():
            match = re.search(r"(?:^|/)((?:images|labels)(?:Tr|Va))/(amos_(\d{4})[.]nii[.]gz)$", member.filename)
            if not match or int(match[3]) > 500:
                continue  # CT only; MRI and unlabelled challenge test excluded.
            target = output / match[1] / match[2]
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.is_file() and target.stat().st_size == member.file_size:
                # Revalidate CRC so interrupted extraction can be safely resumed.
                import zlib
                crc = 0
                with target.open("rb") as source:
                    for block in iter(lambda: source.read(8 * 1024 * 1024), b""):
                        crc = zlib.crc32(block, crc)
                if crc == member.CRC:
                    continue
            temporary = target.with_suffix(".part")
            with zipped.open(member) as source, temporary.open("wb") as stream:
                for block in iter(lambda: source.read(8 * 1024 * 1024), b""):
                    stream.write(block)
            temporary.replace(target)
    print(json.dumps({"amos_extracted": str(output), "source_md5_verified": True}))


def cohort_index(args):
    amos, pediatric, prepared = Path(args.amos), Path(args.pediatric), Path(args.prepared)
    sites = {int(r["amos_id"]): r["Site"] for r in csv.DictReader(open(args.amos_meta, newline=""))}
    rows = []
    roster = json.loads((INST / "admin/totalseg_v1_pediatric_roster.json").read_text())["cases"]
    for case in roster:
        patient = case["patient_id"]
        ct, rt = pediatric / (patient + "-CT.zip"), pediatric / (patient + "-RTSTRUCT.zip")
        if not ct.is_file() or not rt.is_file():
            raise ValueError("Pediatric archive pair missing: " + patient)
        rows.append(dict(patient_id=patient, site="pediatric",
            image=str((prepared / patient / "image.nii.gz").resolve()),
            reference=str((prepared / patient / "reference.nii.gz").resolve()),
            ct_zip=str(ct.resolve()), rt_zip=str(rt.resolve())))
    adults = []
    for split in ("Tr", "Va"):
        for label in sorted((amos / ("labels" + split)).glob("amos_*.nii.gz")):
            case = int(label.name.split("_")[1].split(".")[0])
            if case > 500:
                continue
            image = amos / ("images" + split) / label.name
            if not image.is_file() or sites.get(case) not in ("center", "people"):
                raise ValueError("AMOS image/site join unavailable")
            adults.append(dict(patient_id="AMOS-" + str(case).zfill(4), site=sites[case],
                image=str(image.resolve()), reference=str(label.resolve()), ct_zip="", rt_zip=""))
    if len(adults) != 300 or len({r["patient_id"] for r in adults}) != 300:
        raise ValueError("Expected exactly 300 distinct labelled AMOS CTs")
    if sum(r["site"] == "center" for r in adults) != 200 or sum(r["site"] == "people" for r in adults) != 100:
        raise ValueError("AMOS center/people site counts differ from the audited join")
    rows.extend(adults)
    with open(args.output, "w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(json.dumps({"patients": len(rows), "pediatric": 359, "amos_center": 200, "amos_people": 100}))


def prepare_index(args):
    rows = list(csv.DictReader(open(args.cases, newline="")))
    if not 0 <= args.index < len(rows):
        raise ValueError("Index outside cohort roster")
    row = rows[args.index]
    if row["site"] == "pediatric":
        aliases = json.loads(Path(args.roi_aliases).read_text()) if args.roi_aliases else None
        pediatric_case(row["patient_id"], row["ct_zip"], row["rt_zip"], Path(row["image"]).parent,
                        aliases=aliases, slice_tolerance_mm=args.slice_tolerance_mm)
    else:
        import nibabel as nib
        import numpy as np
        image, mask = nib.load(row["image"]), nib.load(row["reference"])
        if image.shape != mask.shape or not np.allclose(image.affine, mask.affine, rtol=0, atol=1e-4):
            raise ValueError("AMOS native image/reference geometry differs")
    print(json.dumps({"prepared_case_index": args.index}))


def predict(args):
    # One row/index per bounded pod job; whole cohorts use a scheduler job array.
    rows = list(csv.DictReader(open(args.cases, newline="")))
    if args.index < 0 or args.index >= len(rows):
        raise ValueError("Case index outside roster")
    row = rows[args.index]
    if not {"patient_id", "site", "image", "reference"}.issubset(row):
        raise ValueError("Roster requires patient_id,site,image,reference")
    output = Path(args.output) / row["patient_id"]
    output.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, DSIMAGING_MODELS=str(Path(args.models).resolve()),
        DSIMAGING_MODEL_REGISTRY=str(Path(args.models).resolve() / "registry"),
        DSHPC_CFG_DEVICE=args.device, DSHPC_CFG_NR_THR_RESAMP=str(args.threads),
        DSHPC_CFG_NR_THR_SAVING=str(args.threads), PYTHONDONTWRITEBYTECODE="1",
        OPENBLAS_NUM_THREADS=str(args.threads), OMP_NUM_THREADS=str(args.threads))
    command = [sys.executable, str(INST / "python/dsimaging_seg_totalseg_v1.py"),
        "--input", str(Path(row["image"]).parent), "--output", str(output / "inference"),
        "--image", row["image"], "--sample-id", row["patient_id"]]
    with (output / "inference.log").open("w") as log:
        subprocess.run(command, env=env, stdout=log, stderr=subprocess.STDOUT,
                       check=True, timeout=args.timeout)
    manifest = json.loads((output / "inference/seg_manifest.json").read_text())
    prediction = manifest["samples"][row["patient_id"]]["primary_mask"]
    from dsimaging_qc_metrics import segmentation_metrics
    label_map = PEDIATRIC_LABEL_MAP if row["site"] == "pediatric" else LABEL_MAP
    metrics = segmentation_metrics(prediction, row["reference"], label_map=label_map,
        absent_reference="missing", hd95="max_directed", aggregate=args.aggregate)
    # Measurements are private administrator evidence, never sent to the analyst.
    write_json(output / "result.json", dict(row, prediction=prediction, metrics=metrics,
        label_map=label_map, aggregate=args.aggregate, resolution_mm=1.5,
        evidence_label="TotalSegmentator 1.5.7 candidate historical replay"))
    print(json.dumps({"completed_case_index": args.index, "output": str(output)}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("sample")
    p.add_argument("--samples", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--roi-aliases")
    p = sub.add_parser("bundle")
    p.add_argument("--models", required=True)
    p = sub.add_parser("prefetch")
    p.add_argument("--variant", choices=("cpu", "cuda124"), default="cuda124")
    p.add_argument("--output", required=True)
    p = sub.add_parser("prepare_pediatric")
    for name in ("patient", "ct-zip", "rt-zip", "output"):
        p.add_argument("--" + name, required=True)
    p.add_argument("--roi-aliases")
    p.add_argument("--slice-tolerance-mm", type=float, default=0.01)
    p = sub.add_parser("predict")
    for name in ("cases", "models", "output"):
        p.add_argument("--" + name, required=True)
    p.add_argument("--index", type=int, required=True)
    p.add_argument("--device", choices=("cpu", "gpu", "auto"), default="gpu")
    p.add_argument("--threads", type=int, default=2)
    p.add_argument("--timeout", type=int, default=850)
    p.add_argument("--aggregate", choices=("available", "complete"), default="available")
    p = sub.add_parser("download_pediatric")
    p.add_argument("--index", type=int, required=True)
    p.add_argument("--output", required=True)
    p = sub.add_parser("extract_amos")
    p.add_argument("--archive", required=True)
    p.add_argument("--output", required=True)
    p = sub.add_parser("cohort_index")
    for name in ("amos", "amos-meta", "pediatric", "prepared", "output"):
        p.add_argument("--" + name, required=True)
    p = sub.add_parser("prepare_index")
    p.add_argument("--cases", required=True)
    p.add_argument("--index", type=int, required=True)
    p.add_argument("--roi-aliases")
    p.add_argument("--slice-tolerance-mm", type=float, default=0.01)
    args = parser.parse_args()
    globals()[args.command](args)


if __name__ == "__main__":
    main()
