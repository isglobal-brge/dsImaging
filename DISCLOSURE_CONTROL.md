# dsImaging disclosure control — ordinary DataSHIELD data

Updated 3 December 2026. dsImaging derives patient measurements and assigns
ordinary R `data.frame` objects in the authorized DataSHIELD session. Statistics
are performed by dsBase/dsBaseClient and dsSurvival/dsSurvivalClient. No study
registration, frozen evaluation contract, overlap ledger, dominance rule or
imaging privacy profile is required.

## Assignment boundary

`run$assign("name")`, `ds.imaging.assign(x, newobj, datasources = NULL)` and
`ds.imaging.load_asset()` use the ASSIGN method `imagingLoadAssetDS`. Only an
acknowledgement returns to the client. A patient key is always included, also
when selecting columns, so `ds.merge` can join an authorized Opal clinical table.
The tables have no special class, row-level return method or statistical gates.

| Derived asset | Assigned data frame |
| --- | --- |
| Radiomics | patient key, selected sample key, numeric features |
| Foundation model | patient key, selected sample key, `feature_0001` through `feature_4096`, frozen `risk_score`, `risk_group` |
| Segmentation agreement / QC | patient key, selected sample key, `dice`, `hd95_mm`, image/mask summaries, dimensions and spacing |
| Voxel maps | patient key, selected sample key, numeric `<feature>_mean`, `_q25`, `_q50`, `_q75` measured inside each map's support ROI |
| RT dose | patient key, selected sample key, numeric measurements pivoted into columns per public ROI label |

Every assignment has one row per patient. The default `scans = "first"` selects
the lexicographically smallest canonical sample ID for each patient, regardless
of file or extraction order. This preserves the frozen model's score from one
scan. `scans = "mean"` averages nonmissing numeric measurements within a patient;
an entirely missing measurement stays missing. The sample key is omitted when
scans are averaged. Other values, including an optional declared label, must
agree within patient. `scans = "error"` rejects repeated scans. No mode treats
scans, voxels or multiple ROIs as independent patients. Choose the scientific
rule deliberately; a mean of scan risks is not a newly validated clinical model.

Dice uses the union of positive mask labels as binary foreground. HD95 is the
95th percentile of the concatenated directed surface distances in millimetres,
using physical voxel spacing and face-connected boundaries. Grids must agree.
Both masks empty gives Dice 1 / HD95 0; one empty gives Dice 0 / missing HD95.
These are per-patient measurements, never a bespoke aggregate evaluation.

## Statistics and previews

Use regular `ds.mean`, `ds.quantileMean`, `ds.summary`, `ds.dim`, `ds.colnames`,
`ds.table`, `ds.glm`, `ds.auc` where installed, `ds.coxph.SLMA`, `ds.survfit` and
standard subsetting. dsBase/dsSurvival own their validity checks and disclosure
controls. dsImaging accepts the same residual risks, including repeated queries
and ordinary clinical joins. It adds no ledger, special regression gate, minimum
of ten, distinct-value requirement, or dominance test.

The optional `ds.imaging.mean`, `.quantileMean`, `.dim` and `.table` conveniences
call dsBaseClient directly. Means use valid-count weighting; quantiles use
**dsBaseClient's weighted approximation**, not exact pooled quantiles. `type =
"combine"`, `"split"`, or `"both"` selects the same standard outputs. Upstream
`ds.quantileMean` 6.3.5 supports only combine/split: the imaging both form wraps
those unmodified results as `Study.Specific` and `Combined`. Resource metadata
and column-name unions use the same two-component convention. No suppressed or
failed study is silently dropped from a combined metadata result.

Resource metadata describes authorized collections/assets/modalities and their
patient counts. It reports exact admitted counts using standard `nfilter.subset`
(default 3), not buckets. Label distributions use `nfilter.tab` (default 3),
with zero cells allowed and the complete distribution withheld if any nonzero
cell is smaller. Public levels use `nfilter.levels.max` (40) and
`nfilter.levels.density` (0.33); strings use `nfilter.string` (80). Only standard
`nfilter.*` / `default.nfilter.*` settings are read. There is no independent hard
floor overriding a site's standard setting. ASSIGN itself admits small cohorts;
subsequent DataSHIELD aggregate functions decide what can be released.

QC's `image_mean`, `voxel_size_mm3`, and `slice_count` support aggregate image
summaries with dsBase's usual means, tables, quantiles and histograms. An
individual image, mask, voxel map, metadata row or patient identifier is never
returned by an imaging aggregate. Opaque image references support trusted
server-side consumers only; ROI table assignment contains no map arrays.

## Authorization and installation integrity

The platform authorizes the image Resource. Its sample-to-patient mapping and
source objects are checked against complete manifests and content hashes.
Missing, duplicated, cross-attributed, changed or escaping files fail closed.
These are data integrity and authorization checks, not study registration or
statistical disclosure rules. Default metadata roles are `sample_id` and
`patient_id`; custom names are part of registering the image Resource.

Session capabilities retain storage routes and credentials privately. Persistent
asset catalogs, workflow state and publication receipts track files, content
integrity, retries and idempotent jobs. They do not restrict repeated analysis,
patient overlap or statistical estimands. Optional dsFlower feature-view state
remains a same-session trusted-consumer interface; ordinary dsBase tables need
no feature-view registration or clinical-join approval.

Administrators install a capability/flavour, run `prepare()` once (enabled by
default after successful validation), and register image resources. Model recipes
and runtime receipts pin executable/model contents. No per-study operation,
roster, outcome, threshold, ROI-summary or statistics allowlist is configured.
The standard DESCRIPTION/Opal method allowlist separates ASSIGN from AGGREGATE.
Literal-expression checks prevent nested unregistered functions and paths from
bypassing it. Runner/model validation and resource limits protect the execution
boundary, not the statistical risk level.

The optional dsHPC operator runtime revision is honoured when configured.
Without it, prepared capability identities still bind imaging derivations;
dsHPC seals its own runner/package configuration and disables its optional
whole-job cache. See [configuration audit](inst/doc/configuration-audit.md).
