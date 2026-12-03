# Pai/Bontempi real-weight parity gate

Run this on the compute pod, **not the shared 99%-full development host**.
No Torch or model inference was installed/run on that host. `provision_pai.py`
refuses to provision with less than 6 GiB free; allow at least 8 GiB free and
8–16 GiB RAM. The supplied hash lock is CPU-only, so it also runs on a GPU pod
without changing numerical/runtime identity. GPU acceleration needs a separately
reviewed CUDA lock and a new recorded parity run.

The reference is Bontempi's repository tag **`v.2.1.0`**, commit
`981035d8568640f4a58879762cb2fa6d9f4185d1`, and Pai package **`0.0.1a21`**.
The adapter preserves the historical transform recipe using an explicitly pinned
MONAI 1.4.0 / Torch 2.5.1+cpu runtime. This is **not asserted to be the authors'
original complete runtime**. The numerical comparison below is mandatory before
claiming image-feature replication. A current-upstream profile is a separate
experiment, pinned to commit `1f1c0c8725c110c9c70cb466467a55e3160760c9`.

Transfer this dsImaging checkout and the retained
`design/astra/case-studies-evidence/` directory to the pod, preserving
`readiness-index.json`. Only the following evidence subsets are needed:

* `models/fmcib-model_weights.torch`, `literature-other/fmcib_task3.pkl`;
* `samples/{LUNG1-001-CT,LUNG1-002-CT,R01-001-diagnostic-CT,R01-002-diagnostic-CT}.zip`;
* `idc-pai/{nsclc-radiomics_foundation_features,nsclc-radiogenomics_foundation_features,nsclc-radiogenomics_clinical,HarvardRT_foundation_risk}.csv`;
* `clinical/lung1.csv` and `readiness-index.json`.

Do not redownload a whole collection. Dataset terms remain separate: LUNG1 is
CC BY-NC 3.0 and RADIO is CC BY 3.0. The encoder's Zenodo record is CC BY 4.0;
the Dropbox head has **no separate published licence statement**. The recipe
records this ambiguity and does not redistribute either file. Administrators
must establish permitted head use/redistribution for their deployment. FMCIB
preprocessing code is MIT, with the original notice retained in the vendored
seed crop; Bontempi reproduction code is BSD-3-Clause.

## Commands for Claude

From the dsImaging checkout, substitute absolute pod paths:

```bash
timeout 900 python3 pod/provision_pai.py \
  --destination /pod/pai-runtime \
  --evidence /pod/case-studies-evidence

timeout 900 /pod/pai-runtime/venv/bin/python -B pod/run_pai_parity.py \
  --evidence /pod/case-studies-evidence \
  --models /pod/pai-runtime/models \
  --output /pod/pai-parity-historical \
  --mode historical
```

Provisioning fetches only exact hash/size-pinned wheels, installs from that local
wheelhouse, then deletes the wheelhouse. It installs the **already transferred**
audited weights through `dsimaging_model_bundles.py install`, preserving upstream
source/licence metadata and pinning the completed manifest in the registry.
Inference is offline. If four cases exceed 15 minutes on a small CPU, run each
case with `--cases LUNG1-001` (and the other three IDs), using separate output
directories. Do not silently omit a failed case from the parity decision.

`--mode both` also evaluates current-upstream normalization, but only the
historical result can satisfy the historical gate. Exit status 2 means the
historical gate failed or was not evaluated. Default tolerances are fixed at
feature `atol=rtol=1e-4` and absolute risk error `1e-5`; changing these is a new
predeclared experiment, not a way to turn a failed result into a pass.

Retain `parity-report.json`, `head-reference.json`, each profile's
`foundation_summary.json` and `features.csv`, the command, package commit,
runtime/package versions and pod CPU/RAM. These are administrator-side public
sample artifacts, **not analyst-returnable DataSHIELD results**. The report
records max/mean feature error, risk error, per-case pass/fail, input conversion
hashes, source series, bundle digest and the published revision. Report failures
as failures; investigate DICOM conversion, geometry, runtime and transform parity
before drawing any clinical conclusion.

The script converts one CT series at a time with ITK/GDCM and feeds the released
LPS tumour coordinates directly. This avoids inventing source DICOM tags or
relabelling RADIO's erroneous `Heart` SEG. Native NRRD conversion is a new
replay step; its geometry/hash is recorded and remains a potential explanation
for numerical mismatch. For a production admission pipeline, independently
validate CT-to-mask/RTSTRUCT geometry and seed provenance. R01-002 is useful for
input/feature parity but is excluded from historical survival analyses because
it was alive with less than 730 days follow-up.

The released LUNG1/RADIO feature tables contain old embedded clinical columns.
The notebook discards those and joins the separate clinical tables. The script
does the same: RADIO time is `Date of Last Known Alive - CT Date`, death is
`Survival Status == Dead`, LUNG1 uses `Survival.time`/`deadstatus.event`, and
alive patients with time <730 days are excluded for both ROC and Cox replay.
The head's class 1 is survival; death risk is `1 - predict_proba[:,1]` and the
high-risk rule is strictly `risk > 0.460321433153684`. Do not replace last-known-
alive with death date or retain early-censored patients without labelling that
as a separate sensitivity analysis.

No independent per-case LUNG1/RADIO prediction table was identified. The script
compares against all **4096 released features in numeric `pred_0..pred_4095`
order**, and compares risk against the same frozen head applied to those
released features. It labels this prediction reference accordingly. The
HarvardRT table supplies the fixed cutoff, not external-validation predictions.

## Head-only check, with no Torch

```bash
timeout 120 /path/to/existing-numpy-python -B pod/run_pai_parity.py \
  --evidence /path/to/case-studies-evidence \
  --head-only --output /tmp/pai-head-reference
```

This verifies the exact 81,638-byte classifier, reads it with a restricted
NumPy/sklearn-object unpickler, checks shape/classes/finite coefficients, and
applies its fixed coefficients to released features. On the development host:
LUNG1 n=420 AUC=0.6389118083877507; RADIO n=133 AUC=0.6523809523809524; the
HarvardRT risk cutoff is 0.460321433153684. These are reference-feature/head
replays, **not real CT inference, numerical feature parity or federated results**.
