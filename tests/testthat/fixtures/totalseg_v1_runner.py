"""Synthetic provider stand-in verifies the complete offline v1 runner contract."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import nibabel as nib
import numpy as np

python_dir = Path(sys.argv[1]).resolve()
sys.path.insert(0, str(python_dir))
import dsimaging_model_bundles as bundles
from dsimaging_seg_totalseg_v1 import write_native_outputs

with tempfile.TemporaryDirectory() as temporary:
    root = Path(temporary)
    modules = root / "modules"
    (modules / "totalsegmentator").mkdir(parents=True)
    (modules / "totalsegmentator/__init__.py").write_text("")
    (modules / "totalsegmentator/config.py").write_text("def setup_nnunet(): pass\n")
    (modules / "torch.py").write_text("class cuda:\n @staticmethod\n def is_available(): return False\n")
    names = {1: "spleen", 2: "kidney_right", 3: "kidney_left", 4: "gallbladder", 5: "liver", 6: "stomach",
             10: "pancreas", 11: "adrenal_gland_right", 12: "adrenal_gland_left", 56: "duodenum", 104: "urinary_bladder"}
    (modules / "totalsegmentator/map_to_binary.py").write_text("class_map = " + repr({"total": names}))
    (modules / "totalsegmentator/python_api.py").write_text('''
import json, os
from pathlib import Path
import nibabel as nib
import numpy as np
from .config import setup_nnunet
def totalsegmentator(image, output, **kwargs):
    setup_nnunet()
    assert os.environ['RESULTS_FOLDER'] != os.environ['nnUNet_raw_data_base']
    assert kwargs['fast'] is False and kwargs['task'] == 'total' and kwargs['ml'] is False
    assert kwargs['body_seg'] is False and kwargs['preview'] is False
    assert kwargs['nr_thr_resamp'] == 2 and kwargs['nr_thr_saving'] == 3
    output = Path(output); output.mkdir(parents=True, exist_ok=True)
    (output / 'provider-call.json').write_text(json.dumps(kwargs))
    source = nib.load(image)
    data = np.zeros(source.shape, dtype=np.uint8)
    data[1:4, 1:4, 1:4] = 12
    data[5:7, 5:7, 5:7] = 104
    return nib.Nifti1Image(data, source.affine)
''')
    dist = modules / "TotalSegmentator-1.5.7.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text("Name: TotalSegmentator\nVersion: 1.5.7\n")
    models = root / "models"
    folder = models / "totalsegmentator_v1/total"
    files = []
    for model in bundles.TS_V1_MODELS.values():
        for suffix in ("plans.pkl", "fold_0/model_final_checkpoint.model", "fold_0/model_final_checkpoint.model.pkl"):
            relative = "weights/nnUNet/3d_fullres/" + model + "/" + bundles.TS_V1_TRAINER + "/" + suffix
            data = ("test " + relative).encode()
            path = folder / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
            files.append(dict(path=relative, size=len(data), sha256=hashlib.sha256(data).hexdigest()))
    manifest = dict(schema_version=1, provider="totalsegmentator_v1", task="total", upstream_version="1.5.7",
        licence="synthetic", source_url="https://example.test/fixture", download_date="2026-12-03",
        runtime=dict(weights_path="weights", models=[251, 252, 253, 254, 255], folds=[0], resolution_mm=1.5), files=files)
    (folder / "manifest.json").write_text(json.dumps(manifest))
    bundles.register_bundle("totalsegmentator_v1", "total", root=models)
    image = root / "image.nii.gz"
    affine = np.diag([0.75, -1.25, 2.5, 1.0]); affine[:3, 3] = [12.0, -30.0, 40.0]
    nib.save(nib.Nifti1Image(np.zeros((8, 8, 8), dtype=np.int16), affine), image)
    command = [sys.executable, str(python_dir / "dsimaging_seg_totalseg_v1.py"),
               "--input", str(root), "--output", str(root / "output"), "--image", str(image), "--sample-id", "fixture"]
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(modules), str(python_dir)]),
               DSIMAGING_MODELS=str(models), DSIMAGING_MODEL_REGISTRY=str(models / "registry"),
               DSHPC_CFG_DEVICE="cpu", DSHPC_CFG_NR_THR_RESAMP="2", DSHPC_CFG_NR_THR_SAVING="3")
    result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=60)
    assert result.returncode == 0, result.stderr
    entry = json.loads((root / "output/seg_manifest.json").read_text())["samples"]["fixture"]
    combined = nib.load(entry["primary_mask"])
    assert np.array_equal(combined.affine, affine) and combined.shape == (8, 8, 8)
    assert len(entry["mask_files"]) == 11
    assert int(np.count_nonzero(combined.get_fdata() == 12)) == 27
    assert int(np.count_nonzero(combined.get_fdata() == 104)) == 8
    bundles.verify_bundle("totalsegmentator_v1", "total", root=models)
    invalid = affine.copy(); invalid[0, 3] += 1
    try:
        write_native_outputs(image, nib.Nifti1Image(np.zeros((8, 8, 8), np.uint8), invalid), root / "bad", names)
    except ValueError:
        pass
    else:
        raise AssertionError("Geometry mismatch accepted")
    env["DSHPC_CFG_DEVICE"] = "gpu"
    refusal = subprocess.run(command, env=env, text=True, capture_output=True, timeout=60)
    assert refusal.returncode != 0 and "Requested GPU is unavailable" in refusal.stderr
    print(json.dumps(dict(synthetic_provider=True, native_geometry=True, per_organ_masks=11,
                          geometry_mismatch_refused=True, unavailable_gpu_refused=True,
                          model_bundle_unchanged=True, upstream_parameters_checked=True)))
