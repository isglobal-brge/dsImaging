#!/usr/bin/env python3
"""Administrator-only resource fixtures. No client data access is implemented."""
import argparse
import csv
import hashlib
import json
from pathlib import Path


def write_table(path, rows):
    with path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def manifest(root, dataset, records):
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    samples, primary = [], []
    assets = {}
    for key, field, kind in [('images', 'image', 'image_root'), ('masks', 'mask', 'mask_root'),
                              ('predictions', 'prediction', 'mask_root')]:
        if not all(field in row for row in records):
            continue
        import os
        # Collections authorize paths below the manifest root. The SDK requires
        # regular files with exactly one link, so neither symlinks nor hard
        # links are valid admission shortcuts.
        asset_root = root / key
        asset_root.mkdir(exist_ok=True)
        index = []
        for row in records:
            source = Path(row[field]).resolve()
            token = hashlib.sha256(row['sample_id'].encode()).hexdigest()[:24]
            path = asset_root / (token + ''.join(source.suffixes))
            if not path.exists():
                import shutil
                shutil.copyfile(source, path)
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            index.append(dict(sample_id=row['sample_id'], uri=str(path), content_hash=digest,
                              size=path.stat().st_size, source_kind='single_file' if key == 'images' else 'mask_file'))
            if key == 'images':
                relative = str(path.relative_to(asset_root))
                samples.append(dict(sample_id=row['sample_id'], patient_id=row['patient_id'],
                                    source_kind='single_file', n_files=1, modality='CT'))
                primary.append(dict(sample_id=row['sample_id'], source_kind='single_file',
                    primary_uri=relative, files_json=json.dumps([dict(path=relative, role='primary')]),
                    content_hash=digest, n_files=1))
        index_path = root / (key + '.csv')
        write_table(index_path, index)
        assets[key] = dict(kind=kind, uri=str(asset_root), content_hash_index=str(index_path))
    write_table(root / 'samples.csv', samples)
    write_table(root / 'sample_manifests.csv', primary)
    document = dict(schema_version=1, dataset_id=dataset, modality='ct',
        metadata=dict(uri=str(root / 'samples.csv'), format='csv', id_col='sample_id',
                      privacy_unit='patient', privacy_unit_col='patient_id', privacy_unit_canonicalization='trim-utf8-v2'),
        assets=assets, sample_manifests=dict(uri=str(root / 'sample_manifests.csv'), format='csv'),
        content_hash_index=dict(uri=str(root / 'images.csv'), format='csv'))
    path = root / 'manifest.yaml'
    path.write_text(json.dumps(document, indent=2))
    return str(path)


def synthetic(root):
    import numpy as np
    import SimpleITK as sitk
    root = Path(root).resolve()
    output = dict(evidence_label='SYNTHETIC SOFTWARE FIXTURE; not cohort replication', experiments={})
    for experiment in ('lungmask', 'totalseg', 'rider'):
        sites = ('s1', 's2', 's3') if experiment == 'lungmask' else ('pediatric', 'center', 'people') if experiment == 'totalseg' else ('mskcc',)
        output['experiments'][experiment] = {}
        for site_index, site in enumerate(sites):
            rows, repeat = [], []
            for i in range(40):
                patient = '%s_%s_p%03d' % (experiment, site, i)
                folder = root / experiment / site / patient
                folder.mkdir(parents=True)
                z, y, x = np.indices((24, 24, 24))
                image = (-700 + 14*x + 7*y + 3*z + 8*i).astype(np.int16)
                reference = np.zeros_like(image, dtype=np.uint16)
                prediction = np.zeros_like(reference)
                if experiment == 'totalseg':
                    pred_ids = [1,2,3,4,5,6,10,11,12,56,104]
                    ref_ids = [1,2,3,4,6,7,10,11,12,13,14]
                    for j, (p, r) in enumerate(zip(pred_ids, ref_ids)):
                        iz, iy, ix = (j//6)*10+3, ((j//3)%2)*10+3, (j%3)*7+2
                        reference[iz:iz+5, iy:iy+5, ix:ix+4] = (1 << j) if site == 'pediatric' else r
                        shift = (i+j+site_index) % 3
                        prediction[iz:iz+5, iy:iy+5, ix+shift:ix+4+shift] = p
                else:
                    reference[((x-7)**2 + (y-12)**2 + (z-12)**2) < (4+i%2)**2] = 1
                    if experiment == 'lungmask':
                        reference[((x-17)**2 + (y-12)**2 + (z-12)**2) < (4+i%2)**2] = 2
                    prediction = np.roll(reference, (i+site_index)%3, axis=2)
                row = dict(sample_id=patient+'_test', patient_id=patient)
                for name, array in [('image', image), ('mask', reference), ('prediction', prediction)]:
                    path = folder / (name+'.nii.gz')
                    sitk.WriteImage(sitk.GetImageFromArray(array), str(path))
                    row[name] = str(path)
                rows.append(row)
                if experiment == 'rider':
                    path = folder / 'retest.nii.gz'
                    retest = image + (i%5)-2
                    sitk.WriteImage(sitk.GetImageFromArray(retest.astype(np.int16)), str(path))
                    repeat.append(dict(row, sample_id=patient+'_retest', image=str(path)))
            item = dict(records=rows)
            if repeat:
                item['retest_records'] = repeat
            output['experiments'][experiment][site] = item
    return output


def build(root, specification):
    for experiment, sites in specification['experiments'].items():
        for site, data in sites.items():
            dataset = experiment + '_' + site
            data['manifest'] = manifest(Path(root)/'manifests'/dataset, dataset, data['records'])
            if 'retest_records' in data:
                data['retest_manifest'] = manifest(Path(root)/'manifests'/(dataset+'_retest'),
                    dataset+'_retest', data['retest_records'])
    return specification


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('root')
    parser.add_argument('--spec')
    parser.add_argument('--experiments', help='Optional comma-separated subset for bounded independent runs')
    args = parser.parse_args()
    spec = json.loads(Path(args.spec).read_text()) if args.spec else synthetic(Path(args.root)/'data')
    if args.experiments:
        selected = args.experiments.split(',')
        if not set(selected).issubset(spec['experiments']):
            raise ValueError('Unknown experiment requested')
        spec['experiments'] = {name: spec['experiments'][name] for name in selected}
    spec = build(args.root, spec)
    (Path(args.root)/'fixture.json').write_text(json.dumps(spec, indent=2))
