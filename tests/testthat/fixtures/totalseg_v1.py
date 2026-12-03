"""Dependency-free v1 bundle audit; synthetic file bytes, never real inference."""
import copy
import hashlib
import json
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, sys.argv[1])
import dsimaging_model_bundles as bundles


def refused(callback):
    try:
        callback()
    except bundles.ModelBundleError:
        return
    raise AssertionError("Expected refusal")


with tempfile.TemporaryDirectory() as temporary:
    root = Path(temporary)
    folder = root / "totalsegmentator_v1/total"
    files = []
    for model in bundles.TS_V1_MODELS.values():
        for suffix in ("plans.pkl", "fold_0/model_final_checkpoint.model", "fold_0/model_final_checkpoint.model.pkl"):
            name = "weights/nnUNet/3d_fullres/" + model + "/" + bundles.TS_V1_TRAINER + "/" + suffix
            data = ("synthetic " + name).encode()
            path = folder / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
            files.append(dict(path=name, size=len(data), sha256=hashlib.sha256(data).hexdigest()))
    manifest = dict(schema_version=1, provider="totalsegmentator_v1", task="total",
        upstream_version="1.5.7", licence="test only", source_url="https://example.test/fixture",
        download_date="2026-12-03", runtime=dict(weights_path="weights", models=[251, 252, 253, 254, 255],
        resolution_mm=1.5, folds=[0]), files=files)
    (folder / "manifest.json").write_text(json.dumps(manifest))
    result = bundles.register_bundle("totalsegmentator_v1", "total", root=root)
    assert result["ready"] and len(result["manifest"]["files"]) == 15
    bad = copy.deepcopy(manifest)
    bad["upstream_version"] = "2.4.0"
    refused(lambda: bundles._manifest(bad, "totalsegmentator_v1", "total"))
    for key, value in (("models", [251]), ("resolution_mm", 3.0), ("folds", [1])):
        bad = copy.deepcopy(manifest)
        bad["runtime"][key] = value
        refused(lambda: bundles._manifest(bad, "totalsegmentator_v1", "total"))
    bad = copy.deepcopy(manifest)
    bad["files"] = bad["files"][:-1]
    refused(lambda: bundles._manifest(bad, "totalsegmentator_v1", "total"))
    target = folder / files[0]["path"]
    target.write_bytes(b"corrupt")
    refused(lambda: bundles.verify_bundle("totalsegmentator_v1", "total", root=root))
    assert bundles.TS_TASK_MODELS["total"] == (291, 292, 293, 294, 295, 297, 298)
    print(json.dumps(dict(v1_required_files=15, negative_cases=6, v2_closure_unchanged=True)))
