# LungMask R231: administrator preparation and validation

The analyst entry point is `dsImagingClient/inst/examples/lungmask-lctsc.R`.
It uses the ordinary collection resource, configurable segmentation and QC,
assigned patient-level measurements, and dsBase statistics. The scripts here
prepare site-local data and validate the installed capability; their files and
per-patient results are not DataSHIELD releases. Preparing a capability does not
register an analysis, study, patient roster or permitted operation.

The R231 recipe pins the original `unet_r231-d5d2fc3d.pth` release, 124,340,403
bytes, SHA-256
`d5d2fc3df432115933491f115b283e94d1f5c841c0e82f6e7bd2d65d3ccde69f`.
LungMask is pinned to 0.2.20, commit
`0653c7019200eb27253c540f731583466fc3c304`. The dedicated
`segmentation-lungmask` capability supplies `lungmask-cpu` and
`lungmask-cuda121` variants, with exact artifact inventories and complete
dependency locks. GPU validation must run on its CUDA 12.1 pod. The original
paper's GPL statement and current code's Apache-2.0 licence are both retained
in the model recipe; no new licence is asserted for the historical checkpoint.

The input is a complete CT in HU. Upstream orients to LPS, clips to
[-1024, 600] HU, crops each axial slice to the body, linearly resizes to
256 × 256, and scales `(HU + 1024) / 1624`. It then predicts, performs its
default volume postprocessing, restores the original grid using nearest
neighbours, and restores the original orientation. `force_cpu`, `batch_size`,
`volume_postprocessing` and `tqdm_disable` remain analyst-selectable. Changing
postprocessing changes the comparison protocol. Direct parity below proves
the adapter agrees with this pinned upstream implementation; it does not prove
that the authors ran exactly this 2024 package version in their 2020 paper.

## Install and prepare

On an administrator workstation/pod, prefetch the exact wheel artifacts listed
in `inst/capabilities/locks/segmentation-lungmask-{cpu,cuda121}.json`, verifying
every declared size and SHA-256. Install the matching hash-locked `.txt` file
from that wheelhouse into Python 3.11 on Linux x86_64. This keeps package and
model downloads outside inference. The CPU reference environment uses
Torch 2.2.2+cpu; the GPU variant uses Torch 2.2.2+cu121. For the administrator
conversion/parity script, additionally install `rt-utils==1.2.7`,
`opencv-python==4.9.0.80`, and its `dataclasses==0.6` dependency. These are not
required by LungMask inference.

Install the checkpoint from its published URL, or use an already verified local
copy through the administrator helper:

```bash
python inst/admin/segmentation_eval_lungmask.py bundle \
  --weight /site/weights/unet_r231-d5d2fc3d.pth --models /site/models
```

In the site's administrator R session, point the normal model directory option
at the same directory and adopt the locked runtime:

```r
options(dsimaging.analysis.home = "/site/dsimaging",
        dsimaging.analysis.models_dir = "/site/models",
        dshpc.home = "/site/dshpc")
# A fresh custom installation needs the ordinary dsHPC runner store.
dir.create(file.path(getOption("dshpc.home"), "runners"), recursive = TRUE,
           showWarnings = FALSE, mode = "0700")
dsImaging::prepare("segmentation-lungmask",
  python = "/site/venvs/lungmask/bin/python", variant = "lungmask-cpu",
  model = list(provider = "lungmask", task = "R231"), enable = TRUE)
```

Use variant `lungmask-cuda121` for the CUDA runtime. The doctor verifies all
installed package files and runs a synthetic UNet forward pass without fetching
weights. Then upload the prepared image/reference collections to the store and
connect their usual resources. The analyst receives resource and asset names.
Prepared server profiles already supply the usual dsHPC storage; preserve their
configured paths when adopting this example.

## Prepare LCTSC and establish parity

`lctsc-test-series.csv` freezes the 24 official test cases and their CT/RTSTRUCT
series UIDs from the public TCIA LCTSC release (CC BY 3.0). S1 is MAASTRO,
S2 MD Anderson, S3 MSKCC. The NBIA metadata's `Site=MGH` is not that acquisition
site key. The complete CT inventory must match the RTSTRUCT references;
duplicate instances, inconsistent geometry and mismatched patients fail.
`NumberOfSeriesRelatedInstances` is checked when supplied; it is optional and
absent from the downloaded LCTSC instances.

```bash
python inst/admin/segmentation_eval_lungmask.py prepare \
  --samples /site/lctsc-zips --output /site/lctsc-prepared
python inst/admin/segmentation_eval_lungmask.py validate \
  --cases /site/lctsc-prepared/cases.csv --patient LCTSC-Test-S1-101 \
  --weight /site/weights/unet_r231-d5d2fc3d.pth --models /site/models \
  --output /site/lctsc-results --stage runner --batch-size 4 --threads 2
python inst/admin/segmentation_eval_lungmask.py validate \
  --cases /site/lctsc-prepared/cases.csv --patient LCTSC-Test-S1-101 \
  --weight /site/weights/unet_r231-d5d2fc3d.pth --models /site/models \
  --output /site/lctsc-results --stage direct --batch-size 4 --threads 2
python inst/admin/segmentation_eval_lungmask.py summarize --output /site/lctsc-results
```

The runner and independent direct `LMInferer` run are separate Python processes;
only the former uses the dsImaging bundle verifier and offline adapter. Parity
requires identical geometry and zero different output voxels. CT/reference
provenance retains archive/instance hashes and source UIDs. Reference polygons
are mapped from physical coordinates to the original CT grid, rounded to voxel
vertices and filled using OpenCV's even-odd rule. An independent rt-utils
rasterization is recorded; floating-point rounding can change a few boundary
voxels. This voxelization is declared because the publication does not freeze
its RTSTRUCT conversion implementation.

Reference `Lung_R` is 1 and `Lung_L` is 2, matching R231. Dice is evaluated for
each lung in 3D, then averaged per patient. HD95 is the maximum of the two
directed 95th percentiles over six-neighbour voxel-centre surfaces in physical
millimetres; a separate SciPy cKDTree implementation checks the distance
calculation. This is a declared convention, and the LCTSC publication supplies
no LCTSC-specific HD95 target. Missing required references remain missing.

## Full cohort on Claude's pod

After preparing the CUDA runtime/checkpoint, run:

```bash
export LUNGMASK_PYTHON=/pod/venvs/lungmask/bin/python
export LCTSC_WORK=/pod/lctsc
export R231_WEIGHT=/pod/weights/unet_r231-d5d2fc3d.pth
export LUNGMASK_DEVICE=gpu
bash inst/admin/run_lungmask_lctsc_pod.sh
```

This downloads only the pinned 24 test cases, validates each archive count,
performs reference conversion, runs adapter and direct inference, and writes
`results/measurements.csv` and `results/published-vs-reproduced.json`. Each
download/inference stage is bounded to 850 seconds. CPU mode is selectable via
`LUNGMASK_DEVICE=cpu`; use separate `--stage runner` / `--stage direct` commands
when replaying a slow case. The expected published target is mean Dice 0.94
over 24 cases. A three-case check establishes capability, not cohort replication.
The prepared site collections can then run through the analyst example on Opal;
only admitted dsBase aggregates and client statistics leave each site.

Sources: [paper](https://doi.org/10.1186/s41747-020-00173-2),
[author manuscript](https://arxiv.org/html/2001.11767v2),
[pinned LungMask code](https://github.com/JoHof/lungmask/tree/0653c7019200eb27253c540f731583466fc3c304),
[original R231 release](https://github.com/JoHof/lungmask/releases/tag/v0.0),
[LCTSC](https://www.cancerimagingarchive.net/collection/lctsc/),
[acquisition-site mapping](https://doi.org/10.1002/mp.14107).
