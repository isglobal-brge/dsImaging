"""Administrator-only bounded synthetic CT sizing; writes no retained images."""
import argparse
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import time

import numpy as np
import SimpleITK as sitk


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--python-dir", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    runner = Path(__file__).parent.parent / "testthat/fixtures/voxel_parity.py"
    results = []
    with tempfile.TemporaryDirectory(prefix="voxel-sizing-") as temporary:
        root = Path(temporary)
        rng = np.random.default_rng(20261203)
        data = rng.integers(-800, 301, size=(96, 256, 256), dtype=np.int16)
        img = sitk.GetImageFromArray(data)
        image_path = root / "image.nii.gz"
        sitk.WriteImage(img, str(image_path))
        for side, batch, texture in ((20, 256, True), (40, 256, True),
                                      (60, 256, True), (60, 32, True), (60, 256, False)):
            mask = np.zeros(data.shape, np.uint8)
            mask[48-side//2:48+side//2, 128-side//2:128+side//2, 128-side//2:128+side//2] = 1
            msk = sitk.GetImageFromArray(mask); msk.CopyInformation(img)
            mask_path = root / "mask.nii.gz"; sitk.WriteImage(msk, str(mask_path))
            parameters = {"setting": {"binWidth": 25, "normalize": False, "label": 1},
                "voxelSetting": {"kernelRadius": 2, "maskedKernel": True, "initValue": 0, "voxelBatch": batch},
                "imageType": {"Original": {}},
                "featureClass": {"firstorder": ["Mean", "Entropy"], "glcm": ["Contrast"]}}
            if not texture: del parameters["featureClass"]["glcm"]
            profile = root / "profile.json"
            profile.write_text(json.dumps({"schema_version": 2, "voxel_based": True,
                "map_geometry": "source_nearest", "pyradiomics": parameters, "selected_features": []}))
            limits = dict(kernel_radius=10, voxel_batch=4096, input_voxels=512*1024**2,
                output_bytes=8*1024**3, memory_mb=6144, timeout_secs=180)
            output = root / ("maps_%d_%d" % (side, batch))
            started = time.monotonic()
            run = subprocess.run([sys.executable, "-B", str(runner), "--cases", "unused",
                "--python-dir", args.python_dir, "--run", str(profile), str(image_path), str(mask_path),
                str(output), json.dumps(limits)], capture_output=True, text=True, timeout=200,
                env=dict(os.environ, OPENBLAS_NUM_THREADS="2", ITK_GLOBAL_DEFAULT_NUMBER_OF_THREADS="2"))
            result = (json.loads(run.stdout.splitlines()[-1]) if run.returncode == 0 else
                      {"status": "failed", "failure": run.stderr.splitlines()[-1]})
            result.update(elapsed_seconds=time.monotonic()-started, source_size=list(img.GetSize()),
                roi_voxels=side**3, voxel_batch=batch, kernel_radius=2, features=3 if texture else 2,
                compressed_bytes=sum(p.stat().st_size for p in output.rglob("*.nii.gz")))
            results.append(result)
            Path(args.output).write_text(json.dumps({"platform": platform.platform(), "cpu": platform.processor(),
                "itk_threads": 2, "cases": results}, indent=2))
            import shutil
            shutil.rmtree(output)
    Path(args.output).write_text(json.dumps({"platform": platform.platform(), "cpu": platform.processor(),
        "itk_threads": 2, "cases": results}, indent=2))
    print(json.dumps(results))


if __name__ == "__main__": main()
