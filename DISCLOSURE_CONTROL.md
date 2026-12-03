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

Administrators select a prepared capability/flavour and register image resources.
Custom image builders use `prepare()` once (enabled after successful validation). Model recipes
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

## Per-method release boundary in 0.7.0

The table covers every method in `DESCRIPTION`. All methods enforce the literal
argument boundary and platform/session authorization. Other exported server APIs
are for trusted local package use and are not remotely exposed by exporting them.

| Methods | What crosses the site boundary |
| --- | --- |
| `imagingMetadataDS` | Safe schema column names, public resource descriptors and patient counts gated by `nfilter.subset`; no metadata values |
| `imagingLabelDistDS` | Only the declared label's distribution, subject to whole-table suppression, level and string filters |
| `imagingAssetsDS` | Public asset-group names and kinds from the admitted manifest; no paths or individual counts |
| `imagingAssetCatalogDS` | Opaque active global derived-asset IDs, coarse kinds and modalities; no paths or provenance rows |
| `imagingValidateDS` | Validation outcome and safe reason codes |
| `imagingCapabilitiesDS`, `imagingPlanCheckDS`, `imagingListModelsDS`, `imagingDescribeProfileDS`, `imagingListProfilesDS` | Installed capability/profile/model descriptors, readiness and public scientific/runtime fingerprints |
| `imagingCollectionStatusDS`, `imagingCollectionRecoverDS`, `imagingCollectionPublishDS`, `imagingWorkflowStatusDS` | Logical workflow state, terminal flag and opaque published references; no private execution children or measurements |
| `imagingInstallModelDS`, `imagingRadiomicsCancelCollectionDS` | Key-authorized operator outcome; disabled without a configured key |
| `imagingInitDS`, `imagingReferenceDS`, `imagingDestroyDS`, `imagingFeatureViewDestroyDS`, `imagingWorkflowDestroyDS` | ASSIGN acknowledgement; handles/references stay in the session |
| `imagingFeatureViewDS`, `imagingLoadAssetDS`, `imagingLoadRadiomicsFeaturesDS` | ASSIGN acknowledgement; authorized patient data or feature views remain server-side |
| `imagingRecoverWorkflowDS`, `imagingPublishRadiomicsAssetDS` | ASSIGN acknowledgement for recovery/publication state |
| `imagingProcessFoundationModelDS`, `imagingProcessRadiomicsCollectionDS`, `imagingProcessRadiomicsAssetDS`, `imagingProcessSegmentationCollectionDS`, `imagingProcessSegmentAndExtractDS`, `imagingProcessAssetWorkflowDS`, `imagingProcessQcCollectionDS`, `imagingConvertCollectionDS` | ASSIGN acknowledgement for an opaque workflow; all input/output rows and pixels stay private |

## Shared knowledge and optional administration

`dshpc.queue_visibility = "shared"` is the default: co-tenant analysts can enumerate
the node's exact logical workflow count by paging, its neutral analysis/imaging
kinds and coarse states, and assign opaque reusable references. `"scoped"`
disables all shared tracking/result/output/assignment methods. It does not isolate
the imaging asset catalogue: independently co-authorized analysts can enumerate
active global assets by ID/kind/modality and reuse them server-side. Reuse requires
the same admitted collection seal, active global status, exact roster and patient
multiplicity. An ID without a freshly authorized collection handle is insufficient.
Separate incompatible studies into distinct stores and OS trust boundaries.

Remote administration is off by default. A configured key is a node-wide secret
on the ordinary DataSHIELD transport, not an authenticated individual role.
Prefer operator-only method profiles. dsHPC's `dshpc.admin_key_file` supports a
mode-0600 bounded JSON file with one/two SHA-256 key digests, optional expirations
and atomic rotation, constant-time comparison and rate limiting. dsImaging's
separate administrative methods currently read `dshpc.admin_key` only and compare
full SHA-256 digests; they do not consume that file or its rate limiter. A file-only
configuration leaves these imaging endpoints disabled. See the
[administrator article](vignettes/articles/administrator.Rmd) for rotation.

## Independently exercised controls

An adversarial analyst review of 0.7.0/0.5.0 under DSLite 1.5.0 and dsBase 6.3.5
verified these controls through the actual DESCRIPTION allowlists:

- Unregistered/internal/local administration calls and nested nonliteral calls
  were refused. Arbitrary Resource injection was refused.
- Label counts `{6, 6}` were released; `{10, 1, 1}` and `{10, 2}` withheld the
  entire table; `{9, 3, 0}` retained the zero. Non-label tabulation was refused.
- Patient count two was withheld and three released; dense level lists were
  suppressed. These are control examples, not clinical results.
- Assigned tables retained one row per patient and exact roster/multiplicity;
  undeclared clinical columns were rejected. A second session needed its own
  collection handle. Imaging shared results carried no client values.
- All five shared dsHPC surfaces were blocked under `"scoped"`; raw job IDs,
  forged bearers and keyless administration were refused. Logs were unavailable.
- Resource credentials stayed private; storage errors were generic. Runner
  parameters were finite JSON data and commands used argv without shell code.

No high or medium finding was reported within that analyst threat model. The
review identified the intentional workflow-existence and co-authorized asset-reuse
channels, optional admin-key authority, and exposure of metadata column names.
It did not establish live Opal/Armadillo allowlists, live S3, malicious-worker/TEE
security, Python scientific correctness, concurrency stress or complete erasure.
Counts and ordinary dsBase queries are not differential privacy; repeated-query
and clinical-join risks remain at the dsBase accepted level.
