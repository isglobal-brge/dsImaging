#!/usr/bin/env python3
"""Compare real Pai inference on four retained public CTs with released features.

No individual-level input or result is a DataSHIELD response. This is a private,
administrator-operated public-sample parity experiment on the compute pod.
Nonzero exit means a selected profile failed its numerical gate, not a clinical result.
"""
import argparse
import csv
from datetime import datetime
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import platform
import shutil
import sys
import tempfile
import time
import uuid
import zipfile

PACKAGE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PACKAGE / "inst/python"))
import dsimaging_foundation as fm

SAMPLES = {
    "LUNG1-001": ("samples/LUNG1-001-CT.zip", "idc-pai/nsclc-radiomics_foundation_features.csv", "PatientID"),
    "LUNG1-002": ("samples/LUNG1-002-CT.zip", "idc-pai/nsclc-radiomics_foundation_features.csv", "PatientID"),
    "R01-001": ("samples/R01-001-diagnostic-CT.zip", "idc-pai/nsclc-radiogenomics_foundation_features.csv", "Case ID"),
    "R01-002": ("samples/R01-002-diagnostic-CT.zip", "idc-pai/nsclc-radiogenomics_foundation_features.csv", "Case ID"),
}
MODES = {"research": (fm.RESEARCH,), "package-a21": (fm.HISTORICAL,),
         "package-1f1c0c8": (fm.CURRENT,), "all": (fm.RESEARCH, fm.HISTORICAL, fm.CURRENT),
         # Existing CLI spellings retain their original meaning, not their old
         # unsupported assertion about the provenance of the released tables.
         "historical": (fm.HISTORICAL,), "current": (fm.CURRENT,),
         "both": (fm.HISTORICAL, fm.CURRENT)}


def profile_results(cases):
    profiles = dict.fromkeys(x["profile"] for x in cases)
    return {p: all(x["features_pass"] and x["risk_pass"] for x in cases if x["profile"] == p)
            for p in profiles}


def verified(evidence, relative, inventory):
    path = evidence / relative
    record = inventory[relative]
    if path.stat().st_size != record["bytes"] or fm.sha256_file(path) != record["sha256"]:
        raise ValueError("Evidence inventory mismatch: " + relative)
    return path


def rows(path):
    with open(path, newline="") as stream:
        yield from csv.DictReader(stream)


def death_risk(features, coef, intercept):
    import numpy as np
    features = np.asarray(features, dtype=np.float64)
    if features.shape != (4096,) or not np.isfinite(features).all():
        raise ValueError("Released feature reference must contain 4096 finite values")
    logit = float(np.dot(features, coef) + intercept)
    return math.exp(-logit) / (1 + math.exp(-logit)) if logit >= 0 else 1 / (1 + math.exp(logit))


def auc(labels, scores):
    positives = [s for y, s in zip(labels, scores) if y == 1]
    negatives = [s for y, s in zip(labels, scores) if y == 0]
    return sum((p > n) + 0.5 * (p == n) for p in positives for n in negatives) / (len(positives) * len(negatives))


def clinical_records(evidence, inventory):
    # The published notebook discards the old outcomes embedded in its feature
    # CSVs and joins these clinical artifacts. Those stale feature-table labels
    # are not interchangeable with the published analysis endpoint.
    lung = verified(evidence, "clinical/lung1.csv", inventory)
    radio = verified(evidence, "idc-pai/nsclc-radiogenomics_clinical.csv", inventory)
    result = {x["PatientID"]: dict(days=float(x["Survival.time"]), event=int(x["deadstatus.event"]))
              for x in rows(lung)}
    for row in rows(radio):
        start = datetime.strptime(row["CT Date"], "%m/%d/%Y")
        last = datetime.strptime(row["Date of Last Known Alive"], "%m/%d/%Y")
        result[row["Case ID"]] = dict(days=(last - start).days, event=int(row["Survival Status"] == "Dead"))
    return result


def head_reference(evidence, inventory):
    """Audits released features/head only; needs NumPy, never Torch or images."""
    import numpy as np
    head = verified(evidence, "literature-other/fmcib_task3.pkl", inventory)
    coef, intercept = fm.load_head(head)
    harvard = verified(evidence, "idc-pai/HarvardRT_foundation_risk.csv", inventory)
    threshold = 1 - float(np.median([float(x["0"]) for x in rows(harvard)]))
    if abs(threshold - fm.RISK_THRESHOLD) > 1e-14:
        raise ValueError("Published HarvardRT threshold did not match the fixed head threshold")
    results = {}
    clinical = clinical_records(evidence, inventory)
    for cohort, file, id_col in [("LUNG1", "nsclc-radiomics_foundation_features.csv", "PatientID"),
                                  ("RADIO", "nsclc-radiogenomics_foundation_features.csv", "Case ID")]:
        path = verified(evidence, "idc-pai/" + file, inventory)
        eligible = []
        predictions = {}
        for row in rows(path):
            risk = death_risk([float(row["pred_" + str(i)]) for i in range(4096)], coef, intercept)
            if row[id_col] in SAMPLES:
                predictions[row[id_col]] = risk
            # Exactly the notebook's historical early-censor exclusion applies
            # to BOTH binary ROC and Cox replay, even though a sensitivity study
            # should retain early-censored patients for time-to-event modelling.
            outcome = clinical[row[id_col]]
            if outcome["event"] == 0 and outcome["days"] < 730:
                continue
            eligible.append((int(outcome["days"] >= 730), 1 - risk))
        results[cohort] = dict(eligible_cases=len(eligible),
            auc_survival_probability=auc([x[0] for x in eligible], [x[1] for x in eligible]),
            public_sample_risk_from_released_features=predictions)
    return dict(scope="Frozen head applied to authors' released features; no image inference or feature parity",
                head_sha256=fm.HEAD_SHA256, head_coef_shape=[1, 4096], head_intercept=intercept,
                risk_threshold=threshold, cohorts=results, real_weight_parity=False)


def dicom_to_nrrd(archive, temporary, output):
    """Read bounded CT archive with ITK/GDCM; retain original DICOM geometry.

    The seed comes from the released feature row rather than relabelling the
    known erroneous RADIO 'Heart' SEG. Mask/RTSTRUCT-based centroid generation
    is a separate geometry-QC task and must not silently change this parity test.
    """
    import itk
    temporary.mkdir()
    with zipfile.ZipFile(archive) as source:
        for i, member in enumerate(source.infolist()):
            if member.is_dir():
                continue
            # No archive-controlled paths are ever extracted.
            with source.open(member) as src, open(temporary / (str(i) + ".dcm"), "wb") as dst:
                shutil.copyfileobj(src, dst)
    generator = itk.GDCMSeriesFileNames.New()
    generator.SetUseSeriesDetails(True)
    generator.SetDirectory(str(temporary))
    ids = list(generator.GetSeriesUIDs())
    if len(ids) != 1:
        raise ValueError("CT archive must contain exactly one GDCM series")
    names = generator.GetFileNames(ids[0])
    # Float HU is intentional: integer-preserving resampling does not match
    # the released features. Preserve native geometry in the NRRD container.
    image = itk.imread(names, itk.F)
    if len(itk.size(image)) != 3:
        raise ValueError("CT conversion did not yield one 3D image")
    itk.imwrite(image, str(output), compression=True)
    return dict(series_uid=str(ids[0]), instances=len(names),
                size=list(map(int, itk.size(image))), spacing=list(map(float, itk.spacing(image))),
                origin_lps=list(map(float, itk.origin(image))),
                direction=itk.array_from_matrix(image.GetDirection()).tolist(),
                converter="ITK/GDCM ImageSeriesReader -> float32 HU NRRD; no reorientation/resampling",
                output_sha256=fm.sha256_file(output))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--models", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--mode", choices=tuple(MODES), default="research",
                        help="Research SimpleITK pipeline (default); package profiles are comparators")
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--retain-patches", action="store_true",
                        help="Keep private patch archives for identical-input numerical comparisons")
    parser.add_argument("--head-only", action="store_true")
    parser.add_argument("--cases", nargs="+", choices=tuple(SAMPLES), default=list(SAMPLES))
    parser.add_argument("--atol", type=float, default=1e-4)
    parser.add_argument("--rtol", type=float, default=1e-4)
    parser.add_argument("--risk-atol", type=float, default=1e-5)
    args = parser.parse_args()
    start = time.monotonic()
    if args.threads < 1:
        raise ValueError("Positive CPU thread count required")
    for key in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "ITK_GLOBAL_DEFAULT_NUMBER_OF_THREADS"):
        os.environ[key] = str(args.threads)
    if any(not math.isfinite(x) or x < 0 for x in (args.atol, args.rtol, args.risk_atol)):
        raise ValueError("Finite nonnegative predeclared tolerances required")
    if args.output.exists():
        raise ValueError("Choose a new output directory; preserve previous parity evidence")
    args.output.mkdir(parents=True)
    inventory = {x["path"]: x for x in json.loads((args.evidence / "readiness-index.json").read_text())["files"]}
    reference = head_reference(args.evidence, inventory)
    clinical = clinical_records(args.evidence, inventory)
    (args.output / "head-reference.json").write_text(json.dumps(reference, indent=2))
    if args.head_only:
        print(json.dumps(reference, indent=2))
        return 0
    if args.models is None:
        raise ValueError("Real inference requires an installed, registered --models bundle")
    import numpy as np
    import torch
    import SimpleITK as sitk
    torch.set_num_threads(args.threads)
    sitk.ProcessObject.SetGlobalDefaultNumberOfThreads(args.threads)
    from dsimaging_model_bundles import verify_bundle
    bundle = verify_bundle("fmcib", "pai-ct-v1", args.models)
    coef, intercept = fm.load_head(Path(bundle["path"]) / bundle["manifest"]["runtime"]["head"])
    profiles = MODES[args.mode]
    report = dict(reference_table_revision="v.2.1.0 / 981035d8568640f4a58879762cb2fa6d9f4185d1",
                  reference_provenance="Pai tables copied into IDC; original extraction environment is not recorded",
                  research_code_revision="d1bdf822a6e9d67ab54fe9752f5326aefbcbcc40",
                  started_utc=datetime.utcnow().isoformat() + "Z",
                  device="cpu", batch_size=1, threads=args.threads, platform=platform.platform(),
                  runner_sha256=fm.sha256_file(PACKAGE / "inst/python/dsimaging_foundation.py"),
                  lock_sha256=fm.sha256_file(PACKAGE / "inst/capabilities/locks/foundation-pai-cpu.json"),
                  bundle_sha256=bundle["manifest_sha256"], feature_tolerances=dict(atol=args.atol, rtol=args.rtol),
                  risk_atol=args.risk_atol, versions={name: importlib.metadata.version(name)
                    for name in ("torch", "monai", "numpy", "itk", "nibabel", "SimpleITK")}, cases=[],
                  timings={},
                  warning="A failed parity gate must be resolved before clinical replication; do not widen tolerances after looking.")
    with tempfile.TemporaryDirectory(prefix="pai-public-parity-", dir=args.output) as tmp:
        scratch = Path(tmp)
        prepared = []
        for patient in args.cases:
            ct, table, column = SAMPLES[patient]
            matches = [r for r in rows(verified(args.evidence, table, inventory)) if r[column] == patient]
            if len(matches) != 1:
                raise ValueError("No unique released feature reference for " + patient)
            row = matches[0]
            native = scratch / (patient + ".nrrd")
            conversion = dicom_to_nrrd(verified(args.evidence, ct, inventory), scratch / patient, native)
            prepared.append(dict(patient=patient, reference=row, conversion=conversion,
                case=dict(token=uuid.uuid4().hex, image_path=str(native), size=native.stat().st_size,
                          sha256=fm.sha256_file(native), seed_lps=[float(row[x]) for x in ("coordX", "coordY", "coordZ")])))
        for profile in profiles:
            profile_start = time.monotonic()
            print("Preparing and inferring " + profile, flush=True)
            archive = scratch / (profile + ".zip")
            patches = fm.prepare_patches(dict(profile=profile, cases=[x["case"] for x in prepared]), archive)
            patch_digests = {x["token"]: x["sha256"] for x in patches["cases"]}
            out = args.output / profile
            fm.infer(archive, out, profile, args.models)
            observed = {r["sample_id"]: r for r in rows(out / "features.csv")}
            for entry in prepared:
                actual = observed[entry["case"]["token"]]
                expected = np.array([float(entry["reference"]["pred_" + str(i)]) for i in range(4096)])
                found = np.array([float(actual[f]) for f in fm.FEATURES])
                reference_risk = death_risk(expected, coef, intercept)
                differences = np.abs(found - expected)
                passed = bool(np.allclose(found, expected, atol=args.atol, rtol=args.rtol))
                risk_difference = abs(float(actual["risk_score"]) - reference_risk)
                report["cases"].append(dict(patient=entry["patient"], profile=profile,
                    preprocessing_sha256=fm.profile_sha256(profile),
                    patch_sha256=patch_digests[entry["case"]["token"]],
                    tumour_seed_source="authors' released feature table; LPS millimetres",
                    conversion=entry["conversion"], max_abs_feature_difference=float(differences.max()),
                    mean_abs_feature_difference=float(differences.mean()), features_pass=passed,
                    features_outside_tolerance=int(np.count_nonzero(differences > args.atol + args.rtol * np.abs(expected))),
                    risk=float(actual["risk_score"]), risk_from_released_features=reference_risk,
                    risk_difference=risk_difference, risk_pass=risk_difference <= args.risk_atol,
                    prediction_reference="same frozen released head applied to released features; not an independent released prediction table",
                    historical_survival_eligible=not (clinical[entry["patient"]]["event"] == 0 and
                                                       clinical[entry["patient"]]["days"] < 730)))
            report["timings"][profile] = time.monotonic() - profile_start
            if args.retain_patches:
                shutil.copyfile(archive, out / "patches.zip")
    report["profile_parity_pass"] = profile_results(report["cases"])
    report["parity_pass"] = all(report["profile_parity_pass"].values())
    report["elapsed_seconds"] = time.monotonic() - start
    (args.output / "parity-report.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    return 0 if report["parity_pass"] else 2


if __name__ == "__main__":
    sys.exit(main())
