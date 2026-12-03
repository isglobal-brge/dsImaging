# Segmentation companions and technical controls

Install dsImaging and dsImagingClient together. These examples assign ordinary
patient data.frames; dsBase/dsSurvival remain responsible for statistical releases.
The administrator prepares capabilities, uploads image/reference collections to
the store, and connects those collections and clinical/label tables as ordinary
resources. No study, analysis, query contract or special threshold is registered.

## Analyst entry points

The installed dsImagingClient `examples` directory contains:

| Script / function | Input resources and analysis |
|---|---|
| `lungmask-lctsc.R` / `lungmask_lctsc()` | R231 prediction; separate left/right lung Dice and HD95; patient mean; source-site summaries and fixed-effect meta-analysis |
| `totalsegmentator-v1-pediatric-amos.R` / `totalsegmentator_v1_pediatric_amos()` | Independent v1 inference; eleven organs; pediatric/adult summaries, Gaussian contrast, per-organ site meta-analysis |
| `ibsi-digital-phantom.R` / `ibsi_digital_phantom()` | Native 3D digital-phantom features and the bundled public 101-feature benchmark subset |
| `rider-test-retest.R` / `rider_test_retest()` | Separate test/retest extractions, patient-key joins, complete-pair ICC(A,1) and Lin CCC |

Each accepts normal DSI login rows (`logins`) or existing logged-in `datasources`.
It merges an authorized `clinical` table by `patient_id` using `ds.merge` and ends
with a `published_vs_reproduced` table. Example after ordinary DSOpal login:

```r
source(system.file("examples", "lungmask-lctsc.R", package = "dsImagingClient"))
result <- lungmask_lctsc(datasources = conns, resource = "images")
```

The initial login form assigns the login table as `clinical`. With existing
connections, assign that authorized table to `clinical` during login. It needs
one unique `patient_id` per person for LCTSC/controls; pediatric/AMOS additionally needs a numeric
`pediatric` indicator. Optional LCTSC `glm_formula`, `cox_formula`, and
`auc=list(pred=...,y=...)` use caller-supplied endpoints. These analyses are not
published LCTSC endpoints; no outcomes are fabricated in real sample runs.
Clinical left joins retain measured patients without a clinical record. Resolve
repeated clinical keys before running an example so joins cannot duplicate measurements.

`predicted_asset` optionally reuses an already admitted prediction collection.
The default submits live inference. Sample DSLite acceptance reuses independently
validated R231 predictions, or the explicitly labelled TotalSegmentator reference
remapping stand-in, then runs the actual measurement jobs through DSI. A positive
synthetic acceptance uses distinct simulated patients and exercises all statistical
calls; its numerical results are software evidence, not reproduced paper results.

A single real sample at each site cannot pass ordinary dsBase gates. The examples
retain missing/unavailable results, including the final comparison table. They
never duplicate real patients, lower filters, invent additional institutions or
silently discard suppressed sites to form a meta-analysis. The single public IBSI
phantom likewise remains one observation; its full numerical benchmark is a
separate administrator control. `ds.quantileMean` pooled values retain upstream
approximate semantics.

## Metric semantics and migration

`ds.imaging.segmentation.metrics()` now accepts `label_map`, `absent_reference`,
`hd95`, and `aggregate`. Default binary foreground behavior is unchanged.

```r
metrics <- dsImagingClient::ds.imaging.segmentation.metrics(
  "prediction", "reference",
  label_map = list(
    right_lung = list(prediction = 1L, reference = 1L),
    left_lung = list(prediction = 2L, reference = 2L)
  ),
  hd95 = "max_directed", aggregate = "complete", datasources = conns
)
metrics$wait()
metrics$assign("measurements", scans = "error")
```

Each named organ produces `dice_ORGAN`, `hd95_mm_ORGAN`, and
`reference_present_ORGAN`. `dice`/`hd95_mm` average organ measurements within a
patient; `n_reference_organs` records availability. Missing reference labels
produce missing scores by default. Choose `absent_reference="empty"` to score an
empty reference or `"error"` to reject it. `aggregate="complete"` requires all
requested organ scores; `"available"` averages finite scores and retains the
organ denominators. These are private measurements, not imaging aggregates.

Prediction/reference selectors are independent integer vectors. An alternative
`prediction_bit` or `reference_bit` selects voxels whose integer bitfield shares
any selected bit. This represents overlapping source ROIs without imposing
an anatomical label priority. The pediatric converter uses bits 1 through 1024
for the ordered eleven-organ vocabulary. The AMOS converter retains released
IDs. Analyst mappings remain configurable by site.

Masks must have matching native size, spacing, origin and direction (absolute
1e-5 geometric tolerance). Scoring never silently resamples. Face-connected
voxel-centre boundaries include image edges. `hd95="pooled"` takes the 95th
percentile of concatenated directed distances; `"max_directed"` takes the maximum
of the separate percentiles. Distances are physical millimetres. Empty/empty
binary masks yield Dice 1 / HD95 0; one empty yields Dice 0 / missing HD95.

RTSTRUCT conversion now rasterizes physical contour coordinates explicitly.
The prior transpose could interchange x/y on a rectangular or asymmetric image.
Recompute affected masks and dependent measurements; existing derived assets are
not overwritten. Geometry tests include a rotated rectangular anisotropic image.

## Administrator controls and pod handoff

- `inst/admin/README-lungmask.md`: exact R231 checkpoint, CPU/CUDA locks,
  conversion, independent direct parity, and `run_lungmask_lctsc_pod.sh` for the
  official 24-case three-institution test set.
- `inst/admin/segmentation_eval_totalseg_v1.py` and its pod companion: pinned
  v1.5.7 / 1.5-mm Tasks 251–255, independent from the 2.4.0 runner; all eleven
  label mappings and native per-organ outputs. See its README for cohort staging.
- `inst/admin/segmentation-eval/CONTROLS.md`: IBSI full feature/configuration
  table with original tolerances; RIDER explicit pairing, ICC/CCC formulations,
  source-specific geometry audit and `controls_pod.sh`.
- `tests/integration/segmentation_eval_admin.R`: strict DSLite service fixture,
  separated from analyst examples. `seg_eval_fixture.py` prepares regular files
  below each admitted collection scope. Fixture credentials/state are temporary.

R231 wrapper/direct parity establishes agreement with the pinned modern runtime,
not the unpublished historical 2020 software environment. The full LCTSC target
is mean Dice .94; the mixed-dataset .98 and HD95 3.14 mm are not LCTSC targets.
For the pediatric transfer study, .73 vs .81 and left adrenal .35 vs .68 are
published targets, with Mann–Whitney P<.001. The Gaussian contrast is explicitly
a different analysis. Overall organ weighting, historical patch version,
voxelization and CI procedures still need reconciliation before an exact
replication claim. One pediatric site cannot identify an age effect separately
from institutional, acquisition and annotation differences.

IBSI results assess supported feature/configuration definitions; no blanket
compliance claim follows. RIDER uses complete paired observations with no
imputation. CCC uses empirical covariance/variance divided by n. ICC(A,1) is the
two-way absolute-agreement single-measurement ANOVA estimator, k=2; estimates
are not clipped, and degenerate denominators remain unavailable. Current masks,
features and reconstruction selection differ from historical in-house studies.

All rows, patient keys, images, masks and feature maps remain site-local. New
work adds assignment parameters and prepared runtimes, not aggregate endpoints.
The only released statistical values are those admitted by dsBase/dsSurvival.
The local signed DSLite worker is a service simulation, without hardware
confidentiality or a claim that the source hospitals operated DataSHIELD nodes.
