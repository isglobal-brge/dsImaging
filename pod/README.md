# Pai released-feature parity: administrator procedure

Use `--mode research` (`pai_ct_research_sitk_v1`) for the released feature tables.
The tables in IDC tag `v.2.1.0`, commit
`981035d8568640f4a58879762cb2fa6d9f4185d1`, were copied from Pai's existing
artifacts; the notebook reads them with its extraction cells commented out.
The notebook's unpinned `pip install ... --pre -U` does not identify their
producer. [Transfer discussion](https://github.com/AIM-Harvard/foundation-cancer-image-biomarker/issues/237),
[notebook](https://github.com/ImagingDataCommons/idc-radiomics-reproducibility/blob/981035d8568640f4a58879762cb2fa6d9f4185d1/notebooks/pai_complete_inference.ipynb).

The research profile follows the 2023 SimpleITK dataset path: float HU,
full-volume linear resampling to 1 mm at the native origin/direction, LPS
physical seed to truncated voxel index, 50-cube crop, LPS patch orientation,
raw-HU padding, then `(HU+1024)/3072` without clipping. The original source
preserves input pixel type; we explicitly use float32, which passes the four
released rows while integer-preserving resampling does not. This reconstructs
the numerical pipeline, not the unpublished original conversion command or
hardware manifest. [Dataset](https://github.com/AIM-Harvard/foundation-cancer-image-biomarker/blob/d1bdf822a6e9d67ab54fe9752f5326aefbcbcc40/fmcib/datasets/ssl_radiomics_dataset.py),
[resampler](https://github.com/AIM-Harvard/foundation-cancer-image-biomarker/blob/d1bdf822a6e9d67ab54fe9752f5326aefbcbcc40/fmcib/datasets/utils.py),
[configuration](https://github.com/AIM-Harvard/foundation-cancer-image-biomarker/blob/d1bdf822a6e9d67ab54fe9752f5326aefbcbcc40/experiments/extract_features.yaml).

The package profiles remain separate: `--mode package-a21` retains the 0.0.1a21
MONAI transform; `--mode package-1f1c0c8` retains the API at commit
`1f1c0c8725c110c9c70cb466467a55e3160760c9`. Both fail comparison against the
released rows. Upstream explicitly reported this API/research discrepancy in
[issue #285](https://github.com/AIM-Harvard/foundation-cancer-image-biomarker/issues/285)
and changed normalization/order in [the fix](https://github.com/AIM-Harvard/foundation-cancer-image-biomarker/commit/64ef469b348942daac14990d8602cbf3c88ade80).
Existing profile hashes and the aliases `historical`, `current`, `both` retain
their behavior. `both` selects the two package comparators; `all` selects all
three real profiles. Exit 0 requires **every selected profile** to pass, so
`both` and `all` are expected to exit 2. A package-only pass is no longer
incorrectly rejected solely because the historical profile was not selected.

## Fixed acceptance criteria

Predeclared for Claude's next run, unchanged from the first run:

* Each of all 4096 features: `abs(observed-reference) <= 1e-4 + 1e-4*abs(reference)`.
* Absolute death-risk difference: `<= 1e-5`.
* All four cases must pass both gates under `--mode research`.

Do not change tolerances after observing the rerun. No GPU/CPU comparison has
been used to relax them. The 3 December 2026 local CPU replay passed with maximum
feature errors of `8.51e-6`, `3.35e-5`, `9.76e-6`, `1.48e-5` for LUNG1-001,
LUNG1-002, R01-001, R01-002 respectively; maximum risk error was `9.90e-10`.
The coordinating workspace retains the source experiments and results in
`design/astra/pai-parity-evidence/local-research-final/`; its report is
`design/astra/pai-parity.report.md`. These results cover four samples, not the
full cohorts or clinical validity.

## Inputs and runtime

Transfer this **fix/pai-parity** checkout and these retained evidence files,
preserving their relative paths and `readiness-index.json`:

* `models/fmcib-model_weights.torch`, `literature-other/fmcib_task3.pkl`;
* `samples/LUNG1-001-CT.zip`, `samples/LUNG1-002-CT.zip`,
  `samples/R01-001-diagnostic-CT.zip`, `samples/R01-002-diagnostic-CT.zip`;
* `idc-pai/nsclc-radiomics_foundation_features.csv`,
  `idc-pai/nsclc-radiogenomics_foundation_features.csv`,
  `idc-pai/nsclc-radiogenomics_clinical.csv`, `idc-pai/HarvardRT_foundation_risk.csv`;
* `clinical/lung1.csv`, `readiness-index.json`.

No new cohort download is required. Provision a fresh CPython 3.11 Linux x86_64
runtime with at least 6 GiB free disk (8 GiB recommended), 8–16 GiB RAM and four
CPU threads. The lock pins Torch 2.5.1+cpu, MONAI 1.4.0, ITK 5.4.0 and SimpleITK
2.2.1. The Torch wheel size is now pinned to 174729454 bytes. These are replay
runtime versions, not a reconstruction of every original dependency.
[Lock](../inst/capabilities/locks/foundation-pai-cpu.json).

## Commands for Claude

Use a new runtime/output path; preserve the first run. From the transferred
checkout, substitute the actual absolute pod paths:

```bash
git branch --show-current
git rev-parse HEAD
mkdir -p /pod/pai-parity-rerun-logs
set -o pipefail
timeout 900 python3 pod/provision_pai.py \
  --destination /pod/pai-runtime-v2 \
  --evidence /pod/case-studies-evidence \
  2>&1 | tee /pod/pai-parity-rerun-logs/provision.log

timeout 900 /pod/pai-runtime-v2/venv/bin/python -B pod/run_pai_parity.py \
  --evidence /pod/case-studies-evidence \
  --models /pod/pai-runtime-v2/models \
  --output /pod/pai-parity-research-v2 \
  --mode research --threads 4 --retain-patches \
  --atol 1e-4 --rtol 1e-4 --risk-atol 1e-5 \
  2>&1 | tee /pod/pai-parity-rerun-logs/parity.log
```

Allow approximately 2–5 minutes for provisioning and 1–3 minutes for four-case
CPU inference, depending on network/storage and CPU. These are planning
estimates: the local 8-vCPU host completed the gate in 39 seconds with four
threads (16 seconds for preprocessing/inference, the remainder for reference
checks, conversion and setup). Each command is capped at 15 minutes. If a slow
pod hits that cap, run the four IDs separately with `--cases`, distinct output
directories, and the same tolerances; all four still must pass.

Provisioning validates sizes before downloading, checks wheel hashes, installs
without a resolver/cache, checks dependencies, registers the audited transferred
weights, and deletes its wheelhouse. Inference is offline. The optional
comparators can be rerun with the same command and a fresh output directory,
substituting `--mode both`; its exit 2 is expected and must be retained as such.

Retain the checkout commit, full commands and exit statuses, `lscpu`, `free -h`,
`python -m pip freeze`, both logs, `head-reference.json`, `parity-report.json`,
and each profile's `features.csv`, `foundation_summary.json`, `patches.zip`.
The report includes versions, device/batch/threads, elapsed times, runner/lock
hashes, native conversion geometry, patch digests and per-case gates. Patches
allow a later CPU/GPU experiment on identical inputs without changing the
preprocessing. A CUDA experiment requires its own recorded runtime; this lock
is CPU-only even on a GPU pod.

## Interpretation and disclosure

The converter reads a single CT series with ITK/GDCM as float32 HU and writes
native NRRD without reorientation/resampling. Seeds come directly from the
released feature rows in LPS millimetres. This avoids changing the seed while
investigating preprocessing. It does not validate the semantic identity of
RADIO's source `Heart` SEG label. Production seed/segmentation admission remains
an administrator task. [Runner](run_pai_parity.py).

The risk reference is the **same frozen head applied to released features**,
not an independent released LUNG1/RADIO prediction table. The head's class 1 is
survival; risk is its complement. The HarvardRT table supplies the cutoff
`0.460321433153684`. Clinical replay joins the separate clinical tables and
excludes early-censored patients as the notebook does. R01-002 participates in
feature parity despite being excluded from that survival replay.
[Reference notebook](https://github.com/ImagingDataCommons/idc-radiomics-reproducibility/blob/981035d8568640f4a58879762cb2fa6d9f4185d1/notebooks/pai_complete_inference.ipynb).

These are private administrator-operated public-sample checks. Images, patches,
feature rows, seeds and predictions are server-side artifacts, never DataSHIELD
aggregate responses. Production analysts explicitly select
`profile="pai_ct_research_sitk_v1"` through the exported client function; no
paths or runtime controls are exposed. Existing approved aggregate gates and
site/delegation protections apply. [Capability documentation](../inst/doc/foundation-model.md).

A small NumPy-only reference check remains available:

```bash
timeout 120 /path/to/numpy-python -B pod/run_pai_parity.py \
  --evidence /path/to/case-studies-evidence \
  --head-only --output /tmp/pai-head-reference-new
```

It checks the released head/features, not image inference. Artifact licence and
source metadata remain in the [model recipe](../inst/capabilities/recipes/fmcib-pai-ct-v1.json);
this checkout contains neither checkpoint nor clinical data.
