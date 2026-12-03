#!/usr/bin/env python3
"""Generate small, wholly synthetic CT admission fixtures; no patient data."""
import argparse
import csv
import hashlib
import json
from pathlib import Path


def table(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def create(root, dataset, kind, n=None):
    root.mkdir(parents=True)
    image_root = root / "images"
    image_root.mkdir()
    mask_root = root / "masks"
    mask_root.mkdir()
    rows, manifests, images, masks = [], [], [], []
    n = n if n is not None else (40 if kind == "foundation" else 4)
    for index in range(n):
        sample = dataset + "_scan_%02d" % index
        patient = dataset + "_person_%02d" % index
        if kind == "foundation":
            path = image_root / (sample + ".json")
            hu = -950 + 100 * index
            volume = dict(schema_version=1, modality="CT", shape=[8, 8, 8],
                          spacing=[1, 1, 1], origin_lps=[0, 0, 0],
                          values=[hu + (voxel % 11) for voxel in range(512)])
            path.write_text(json.dumps(volume, separators=(",", ":")))
        else:
            import numpy as np
            import SimpleITK as sitk
            shape = (20, 20, 20)
            z, y, x = np.indices(shape)
            values = (-850 + x * 25 + y * 4 + z * 2 + index * 10).astype(np.int16)
            image = sitk.GetImageFromArray(values)
            path = image_root / (sample + ".nii.gz")
            sitk.WriteImage(image, str(path))
            roi = ((x - 10)**2 + (y - 10)**2 + (z - 10)**2 < (5 + index % 2)**2)
            mask = sitk.GetImageFromArray(roi.astype(np.uint8))
            mask.CopyInformation(image)
            mask_path = mask_root / (sample + ".nii.gz")
            sitk.WriteImage(mask, str(mask_path))
            masks.append(dict(sample_id=sample, uri=str(mask_path),
                              content_hash=hashlib.sha256(mask_path.read_bytes()).hexdigest(),
                              size=mask_path.stat().st_size, source_kind="mask_file"))
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        rows.append(dict(sample_id=sample, patient_id=patient, source_kind="single_file", n_files=1,
                         modality="CT", seed_role="tumour_seed", coordX=3.0, coordY=3.0, coordZ=3.0))
        manifests.append(dict(sample_id=sample, source_kind="single_file", primary_uri=path.name,
                              files_json=json.dumps([dict(path=path.name, role="primary")]),
                              content_hash=digest, n_files=1))
        images.append(dict(sample_id=sample, uri=str(path), content_hash=digest,
                           size=path.stat().st_size, source_kind="single_file"))
    table(root / "samples.csv", rows)
    table(root / "sample_manifests.csv", manifests)
    table(root / "images.csv", images)
    assets = dict(images=dict(kind="image_root", uri=str(image_root)))
    if masks:
        table(root / "masks.csv", masks)
        assets["masks"] = dict(kind="mask_root", uri=str(mask_root),
                              content_hash_index=str(root / "masks.csv"))
    manifest = dict(schema_version=1, dataset_id=dataset, modality="ct",
                    metadata=dict(uri=str(root / "samples.csv"), format="csv", id_col="sample_id",
                                  privacy_unit="patient", privacy_unit_col="patient_id",
                                  privacy_unit_canonicalization="trim-utf8-v2"), assets=assets,
                    sample_manifests=dict(uri=str(root / "sample_manifests.csv"), format="csv"),
                    content_hash_index=dict(uri=str(root / "images.csv"), format="csv"))
    # JSON is a YAML subset and is accepted by the normal manifest reader.
    (root / "manifest.yaml").write_text(json.dumps(manifest, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("root")
    parser.add_argument("--kind", choices=("foundation", "radiomics"), required=True)
    args = parser.parse_args()
    for site in ("site_a", "site_b"):
        create(Path(args.root).resolve() / site, site, args.kind)


if __name__ == "__main__":
    main()
