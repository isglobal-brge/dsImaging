# TotalSegmentator v1: administrator preparation and cohort replay

The analyst entry point is `dsImagingClient/inst/examples/totalsegmentator-v1-pediatric-amos.R`.
It uses the exported `ds.imaging.segmenter.totalsegmentator_v1()` constructor,
ordinary imaging resources and assigned patient-level measurements. The files
here prepare capabilities and data; their images, masks, identifiers and
per-patient results stay at the site. No study, analysis or operation is
registered. A full replay needs the administrator setup once, followed by the
analyst script on the three site resources.

The dedicated `segmentation-totalseg-v1` capability has `v1-cpu` and
`v1-cuda124` variants. Its provider is `totalsegmentator_v1`; the existing
`totalsegmentator` provider continues to use its separate 2.4.0 runtime. The
new capability freezes TotalSegmentator 1.5.7, nnunet-customized 1.2, Torch
2.5.1 and the 1.5-mm total model, with the five original Tasks 251–255 and
fold 0. Exact source/wheel artifacts and model files are SHA-256 pinned in
`inst/capabilities/locks/segmentation-totalseg-v1-*` and
`inst/capabilities/totalsegmentator-v1-model.json`.

Upstream code at `951f07b9721404f5a4306236358d1d7cab1e3610` performs canonical
reorientation, cubic image resampling to 1.5 mm, inference with
`nnUNetTrainerV2_ep4000_nomirror`, no test-time mirroring, nearest-neighbour
label resampling and restoration of native geometry. The adapter calls that
API with `fast=FALSE` and body cropping disabled. It saves the returned
combined mask with official v1 IDs plus individual organ masks. Native shape
and affine must agree with the input within 0.0001 mm. Devices, ROI subsets,
resampling/saving threads and the upstream split option are configurable.
The verified weight tree is immutable during inference; nnU-Net's unused
raw/preprocessed bookkeeping directories are job-local. Model downloading and
usage telemetry are disabled during inference.

This is a candidate historical replay. The Chatterjee publication specifies
v1 and 1.5 mm but does not freeze its TotalSegmentator patch version or complete
evaluation implementation. Package 1.5.7 is an explicit choice, and changing
ROI eligibility, reference rasterization or averaging changes the comparison.
The local evidence used real scans with reference-remapping stand-ins and a
synthetic provider contract test. Real v1 inference and installation of this
complete locked runtime still require the pod run below.

The eleven structures use these exact mappings:

| Organ | v1 prediction ID | AMOS label | Pediatric reference bit |
|---|---:|---:|---:|
| spleen | 1 | 1 | 1 |
| kidney_right | 2 | 2 | 2 |
| kidney_left | 3 | 3 | 4 |
| gallbladder | 4 | 4 | 8 |
| liver | 5 | 6 | 16 |
| stomach | 6 | 7 | 32 |
| pancreas | 10 | 10 | 64 |
| adrenal_gland_right | 11 | 11 | 128 |
| adrenal_gland_left | 12 | 12 | 256 |
| duodenum | 56 | 13 | 512 |
| urinary_bladder | 104 | 14 | 1024 |

Pediatric RTSTRUCTs can contain overlapping independent organ contours. Their
reference NIfTI therefore uses bits, preserving every selected contour, and
the metric mapping uses `reference_bit` rather than `reference`. The fixed bit
order is the table order. Individual binary reference files are retained too.
The converter verifies patient/series/frame identities and referenced CT
instances before rasterizing physical coordinates onto the original grid.
The explicit pediatric slice tolerance is 0.01 mm, accommodating the observed
0.0025-mm source-coordinate rounding; coordinates are not projected or
resampled. `--slice-tolerance-mm` and a JSON `--roi-aliases` mapping are
available for audited alternatives. Empty or absent reference structures
remain missing, and `organ-eligibility.json` records that decision. The sample
case has six of the eleven structures; its absent five are not perfect scores.

The default per-patient mean uses available organs, with their count recorded.
`predict --aggregate complete` instead requires all eleven. HD95 uses the
maximum of two directed 95th percentiles over six-neighbour voxel-centre
surfaces in physical millimetres. Neither an exact Mann–Whitney P value nor
the publication's CI construction follows from released site moments; the
analyst example labels its summary-based comparisons accordingly.

On a Linux x86_64 pod with Python 3.11 and the revised dsHPC/dsImaging R
packages installed, reserve at least 200 GB of persistent scratch for the
cohort, model/runtime artifacts and outputs. The capability requests four CPU
slots, 16 GB RAM and one GPU for `v1-cuda124`; allow additional RAM for large
volumes. Whole-body CPU 1.5-mm inference can exceed a 15-minute job, so GPU
jobs are the full-cohort default. CUDA 12.4 availability is checked by the
capability probe. The GPU software artifacts alone total about 3.45 GB; they
are intentionally fetched only on the pod. No package or checkpoint is
downloaded during analyst inference.

Set the locations, then execute each setup command separately. Downloads and
worker processes have explicit bounds below 900 seconds; repeat a timed-out
resumable download. Software provisioning is split into artifact prefetch,
build tooling and runtime installation. MedPy and p-tqdm artifacts are source distributions, so a standard
Python build toolchain is useful; the pinned build/runtime closures are
provided, and `pip check` plus the capability doctor must pass before use.

```bash
export POD_WORK=/pod/totalseg-v1
export DSIMAGING_INST=/path/to/installed/dsImaging
export VARIANT=cuda124
export DEVICE=gpu
bash "$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1_pod.sh" prefetch
bash "$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1_pod.sh" software-build
bash "$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1_pod.sh" software
bash "$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1_pod.sh" weights
bash "$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1_pod.sh" capability
bash "$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1_pod.sh" download-amos
bash "$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1_pod.sh" extract-amos
```

The capability step initializes a writable normal dsHPC home before preparing
the runtime. `DSHPC_HOME`, `DSIMAGING_ANALYSIS_HOME`, `DSIMAGING_MODELS`,
`PYTHON_BASE`, and `RSCRIPT` can override defaults. To use CPU, select
`VARIANT=cpu` and `DEVICE=cpu` consistently. Model installation downloads the
five exact release archives (1,164,191,031 bytes total), verifies their hashes,
then verifies each of the 25 extracted file hashes. It refuses incompatible
versions, resolutions, folds, missing parts, changed files and unrelated
checkpoint files.

Schedule one `download-pediatric-one` job for each index 0–358, then run
`index` once. The frozen roster is a data-download fixture, not a server-side
analysis registry. It fixes the public v2 release's 359 CT/RTSTRUCT pairs.
The AMOS extraction selects only labelled CTs in training/validation, checks
the release ZIP's published size/MD5, and checks the metadata join gives
exactly 200 `center` and 100 `people` patients. It excludes MRI and unlabelled
challenge test scans.

```bash
# Scheduler supplies CASE_INDEX for one bounded job, in 0..358.
bash "$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1_pod.sh" download-pediatric-one "$CASE_INDEX"
# Once all download jobs succeed:
bash "$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1_pod.sh" index
# Scheduler supplies CASE_INDEX for one bounded job, in 0..658.
bash "$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1_pod.sh" prepare-one "$CASE_INDEX"
bash "$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1_pod.sh" predict-one "$CASE_INDEX"
```

Complete each prepare job before its matching predict job. Retain the source
provenance, organ eligibility, model digest, private inference log and result
JSON. Failed or timed-out jobs must remain explicit exclusions until rerun.
Do not treat the number of successful jobs as the prespecified cohort size.
The predicted NIfTI files can be uploaded as normal store assets, or the
analyst can execute this capability on admitted image resources. At each
site connect the ordinary image/reference resources and clinical/label table;
run the client example with the table's mapping for that site. The three
source populations stay separate, with the adult sites additionally pooled
using admitted moments. The published targets are pediatric/adult mean Dice
0.73/0.81 and left-adrenal Dice 0.35/0.68; local stand-in numbers are not
reproduced model accuracy.

For the already downloaded three-case engineering fixture, run:

```bash
python inst/admin/segmentation_eval_totalseg_v1.py sample \
  --samples /site/small-source-samples --output /site/totalseg-v1-fixture
```

The generated `sample-index.json` identifies every prediction as a reference
remapping stand-in. AMOS remapping is exact. Where pediatric references
overlap, the single-label stand-in prediction uses the last table organ;
the bitset reference keeps all contours. This only tests geometry, labels and
the metric/assignment pipeline. It makes no neural-network accuracy claim.

Sources and retained notices: [v1.5.7 source](https://github.com/wasserth/TotalSegmentator/tree/951f07b9721404f5a4306236358d1d7cab1e3610),
[original v1 weights](https://github.com/wasserth/TotalSegmentator/releases/tag/v1.5.6-weights),
[evaluation](https://pmc.ncbi.nlm.nih.gov/articles/PMC12092917/),
[Pediatric-CT-SEG](https://www.cancerimagingarchive.net/collection/pediatric-ct-seg/),
[AMOS release](https://zenodo.org/records/7262581).
Pediatric data and historical v1 weights identify CC BY 4.0. AMOS's Zenodo
record says CC BY 4.0, its embedded dataset manifest says CC BY-SA 4.0, and
the original publication supplement says CC BY-NC-SA; retain all notices and
attribution for this noncommercial research replay rather than assigning a
new distribution licence to adapted data.
