#!/usr/bin/env python3
"""Prepare a RIDER reconstruction-specific paired manifest from the pinned digest.

Default action downloads metadata only. --download explicitly fetches selected
CT/SEG ZIPs (pod/storage host). It never fetches the complete collection. DICOM
tags establish reconstruction and acquisition timing; SeriesNumber alone does
not identify a reconstruction. All rows and cached metadata remain site-local.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
import datetime as dt
import hashlib
import json
from pathlib import Path
import urllib.request
import xml.etree.ElementTree as ET
import zipfile

BASE = "https://nbia.cancerimagingarchive.net/nbia-api/services/v4/"
DIGEST_URL = "https://www.cancerimagingarchive.net/wp-content/uploads/RIDER-Lung-CT_v3_20240625-nbia-digest.xlsx"
DIGEST_SHA256 = "6f3ccc78ce06e28e8dcb60c27b5f46d8dd5f6fa3e12e2834150ee4ac09944f0b"


def sha256(path):
    result = hashlib.sha256()
    with open(path, "rb") as stream:
        for data in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(data)
    return result.hexdigest()


def download(url, destination, maximum):
    if destination.exists():
        return
    partial = destination.with_suffix(destination.suffix + ".part")
    try:
        with urllib.request.urlopen(url, timeout=120) as response, partial.open("wb") as stream:
            count = 0
            while True:
                block = response.read(1024 * 1024)
                if not block:
                    break
                count += len(block)
                if count > maximum:
                    raise ValueError(f"Transfer exceeded declared bound: {url}")
                stream.write(block)
        partial.replace(destination)
    finally:
        partial.unlink(missing_ok=True)


def digest_records(path):
    ns = {"s": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    with zipfile.ZipFile(path) as archive:
        sheet = ET.fromstring(archive.read("xl/worksheets/sheet1.xml"))
    rows = []
    for row in sheet.findall(".//s:row", ns)[1:]:
        cells = {}
        for cell in row.findall("s:c", ns):
            col = "".join(c for c in cell.attrib["r"] if c.isalpha())
            v, inline = cell.find("s:v", ns), cell.find("s:is", ns)
            if v is not None and v.text is not None:
                cells[col] = v.text
            elif inline is not None:
                cells[col] = "".join(inline.itertext())
        if cells.get("AI", "").startswith("2024-06-25") and cells.get("S") in ("CT", "SEG"):
            rows.append({"patient_id": cells["A"], "study_uid": cells["I"],
                         "series_uid": cells["Q"], "modality": cells["S"],
                         "series_number": cells["X"], "file_size": int(cells["AH"]),
                         "image_count": int(cells["AC"])})
    return rows


def tags(record, cache):
    uid = record["series_uid"]
    path = cache / (uid + ".json")
    # Case-sensitive endpoint and parameter: getDicomTags?SeriesUID=...
    download(BASE + "getDicomTags?SeriesUID=" + uid, path, 1024 * 1024)
    payload = json.loads(path.read_text())
    result = {item["element"]: item["data"] for item in payload}
    if result.get("(0020,000E)") != uid or result.get("(0010,0020)") != record["patient_id"]:
        raise ValueError("Header endpoint returned a different series/patient")
    date = result.get("(0008,0022)", result.get("(0008,0020)", ""))
    time = result.get("(0008,0032)", result.get("(0008,0031)", ""))
    stamp = dt.datetime.strptime(date + time.split(".")[0].ljust(6, "0"), "%Y%m%d%H%M%S")
    return {**record, "thickness": float(result["(0018,0050)"]),
            "kernel": result.get("(0018,1210)", "").upper(), "acquisition_datetime": stamp.isoformat()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--digest", help="Pinned TCIA XLSX; downloaded if omitted")
    parser.add_argument("--output", required=True)
    parser.add_argument("--kernel", default="LUNG")
    parser.add_argument("--thickness", type=float, default=5.)
    parser.add_argument("--max-interval-minutes", type=float, default=60.)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--patient-id", action="append", help="Optional metadata/sample restriction, repeatable")
    parser.add_argument("--overrides", help="Optional CSV patient_id,test_ct_uid,retest_ct_uid for ambiguous pairs")
    parser.add_argument("--download", action="store_true", help="Fetch selected CT/SEG ZIPs; run on pod")
    parser.add_argument("--allow-incomplete-cohort", action="store_true", help="Explicitly accept reported missing/ambiguous patients; never changes pair eligibility")
    args = parser.parse_args()
    out = Path(args.output).resolve(); out.mkdir(parents=True, exist_ok=True)
    cache = out / "tags"; cache.mkdir(exist_ok=True)
    path = Path(args.digest) if args.digest else out / "rider-digest.xlsx"
    if not args.digest:
        download(DIGEST_URL, path, 2 * 1024 * 1024)
    if sha256(path) != DIGEST_SHA256:
        raise ValueError("RIDER digest checksum differs from pinned v3 metadata")
    records = digest_records(path)
    if args.patient_id:
        records = [r for r in records if r["patient_id"] in args.patient_id]
    patients = sorted({r["patient_id"] for r in records})
    seg = {}
    for record in records:
        if record["modality"] == "SEG":
            key = (record["patient_id"], record["study_uid"], record["series_number"])
            if key in seg:
                raise ValueError("Ambiguous CT/SEG SeriesNumber join in digest")
            seg[key] = record
    candidates = [r for r in records if r["modality"] == "CT" and
                  (r["patient_id"], r["study_uid"], r["series_number"]) in seg]
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        headers = list(pool.map(lambda record: tags(record, cache), candidates))
    overrides = {}
    if args.overrides:
        with open(args.overrides) as stream:
            overrides = {r["patient_id"]: r for r in csv.DictReader(stream)}
    selected, issues = [], []
    for patient in patients:
        choices = [r for r in headers if r["patient_id"] == patient and
                   abs(r["thickness"] - args.thickness) < 1e-6 and r["kernel"] == args.kernel.upper()]
        choices.sort(key=lambda r: (r["acquisition_datetime"], r["series_uid"]))
        pairs = []
        for i, first in enumerate(choices):
            for second in choices[i+1:]:
                delta = (dt.datetime.fromisoformat(second["acquisition_datetime"]) -
                         dt.datetime.fromisoformat(first["acquisition_datetime"])).total_seconds() / 60
                if 0 < delta <= args.max_interval_minutes:
                    pairs.append((first, second, delta))
        if patient in overrides:
            want = overrides[patient]
            pairs = [p for p in pairs if p[0]["series_uid"] == want["test_ct_uid"] and
                     p[1]["series_uid"] == want["retest_ct_uid"]]
        if len(pairs) != 1:
            issues.append({"patient_id": patient, "matching_series": choices,
                           "eligible_pairs": len(pairs), "reason": "Require exactly one timing/reconstruction pair; supply explicit UID override if ambiguous"})
            continue
        first, second, delta = pairs[0]
        row = {"patient_id": patient, "site": "MSKCC", "interval_minutes": delta,
               "kernel": args.kernel.upper(), "slice_thickness_mm": args.thickness}
        for phase, ct in (("test", first), ("retest", second)):
            sg = seg[(patient, ct["study_uid"], ct["series_number"])]
            for kind, asset in (("ct", ct), ("seg", sg)):
                uid = asset["series_uid"]
                destination = out / "archives" / (uid + ".zip")
                destination.parent.mkdir(exist_ok=True)
                row[phase + "_" + kind] = str(destination)
                row[phase + "_" + kind + "_uid"] = uid
                if args.download:
                    download(BASE + "getImage?SeriesInstanceUID=" + uid, destination,
                             max(asset["file_size"] * 2, 1024 * 1024))
                    row[phase + "_" + kind + "_sha256"] = sha256(destination)
        selected.append(row)
    (out / "selection_issues.json").write_text(json.dumps(issues, indent=2) + "\n")
    (out / "headers_selected.json").write_text(json.dumps(headers, indent=2) + "\n")
    if selected:
        with (out / "rider_manifest.csv").open("w") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(selected[0])); writer.writeheader(); writer.writerows(selected)
    result = {"expected_patients": len(patients), "selected_pairs": len(selected), "issues": len(issues),
              "images_downloaded": bool(args.download), "digest_sha256": DIGEST_SHA256,
              "kernel": args.kernel.upper(), "slice_thickness_mm": args.thickness,
              "max_interval_minutes": args.max_interval_minutes}
    (out / "selection.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))
    if issues and not args.allow_incomplete_cohort:
        raise SystemExit("Some patients require review; selection_issues.json prevents silent cohort changes")


if __name__ == "__main__":
    main()
