# dsImaging 0.7.0

DataSHIELD imaging Resources, complete patient-aware admission, opaque references
and optional site-side image analysis. Images, masks, patient identifiers and
feature rows remain within the site's approved execution boundary.

## Resource core

Installing and loading dsImaging does not install Python, uv, pip packages,
Torch, models or system packages. `configure` checks bundled manifests only;
it changes no global permissions or R profiles. File/CSV resources work without
Python, dsHPC, Arrow, aws.s3 or processx. Catalog operations use DBI/RSQLite.
Parquet and S3 are explicit optional adapters. Opening a resource always validates
the complete sample/patient roster, object mapping and collection seal.

Other trusted DataSHIELD packages can consume image inputs without radiomics or
segmentation through the [versioned reference contract](inst/doc/reference-contract.md).
`imagingReferenceDS()` assigns an opaque session object; `imagingResolveReference()`
is the private same-site package API, never an aggregate method.

## Analyst session

Use dsImagingClient 0.7.0, R >= 4.2 and DSI >= 1.5. Both R 4.2/DSI 1.5 and
R 4.3/DSI 1.8 are tested. Resource names and asset aliases are public selectors;
source paths and credentials belong only in administrator configuration.

```r
library(dsImagingClient)
study <- ds.imaging.open(conns, resource = "images")
plan <- study$radiomics(masks = "masks", profile = "aerts_signature:v2",
                        settings = list(bin_width = 25))
plan$check()                       # per-site readiness and scientific agreement
run <- plan$submit()               # rechecks readiness and agreed settings
run$wait(timeout = 240)            # includes validated publication
run$assign("features")             # rows remain assigned at each server
saveRDS(run$reference(), "radiomics-run.rds")
# Apply an approved, patient-aware downstream statistical method to features.

# Following a fresh login and Resource authorization:
study <- ds.imaging.open(new_conns, resource = "images")
run <- study$recover(readRDS("radiomics-run.rds"))
run$wait()
run$assign("features")
```

Save only `run$reference()`, not live objects containing authenticated connections.
References contain logical tracking IDs and public scientific/runtime hashes,
not private handle capabilities. Old symbols alone cannot recover a session.
Status has one contract: `PENDING`/`RUNNING` are unfinished;
`PUBLISHED`/`FAILED`/`CANCELLED` are terminal. Successful collection status validates
and finalises the complete output before returning `is_done=TRUE`.

## Science and reproducibility

Every accepted override contributes to a canonical effective settings document.
Submission validates it with PyRadiomics, snapshots its immutable bytes, and pins
its SHA-256 in the generation, job configuration and asset provenance. Workers
verify that hash before constructing the extractor. Public preflight fingerprints
allow sites to compare scientific settings without disclosing source identities.
See [effective radiomics settings](inst/doc/radiomics-settings.md).

Six region-based profiles and the reinstated voxel profile are supplied.
[Voxel maps](inst/doc/voxel-maps.md) are configurable, source-aligned NIfTI assets
that stay server-side; only frozen patient-gated ROI aggregates may leave.
Aerts v2 selects Energy, Compactness2 and original plus
wavelet-HLH GrayLevelNonUniformity. It is an extraction profile, not a fitted
prognostic model or proof of historical reproduction. Names containing `ibsi` do
not establish IBSI certification. Numerical tests compare independently configured
PyRadiomics; they do not independently validate PyRadiomics' feature definitions.

Reuse is for complete admitted collections. Cross-workflow per-patient reuse is
disabled to avoid a membership channel. Source masks/images bind content hashes
and object versions; corruption cannot be accepted from the staging cache.

## Administrator capabilities

Prepare runtimes explicitly, then enable approved methods for the platform trust
domain. `prepare()` and `doctor()` are local administrator R APIs, absent from the
DataSHIELD method lists. Adoption of an existing runtime verifies exact package
versions/content and representative offline I/O; no interpreter is downloaded.

```r
options(dsimaging.analysis.home = "/var/lib/dsimaging",
        dshpc.home = "/var/lib/dshpc")
dsImaging::doctor()
dsImaging::prepare("radiomics-cpu", python = "/opt/radiomics/bin/python", enable = TRUE)
dsImaging::prepare("segmentation-cpu", variant = "threshold",
                   python = "/opt/threshold/bin/python", enable = TRUE)
dsImaging::doctor(validate = TRUE)
```

`prepare(..., install=TRUE, library=..., wheelhouse=...)` creates a new environment
using the exact hashed runtime and build locks from a prefetched artifact store.
It never installs into an existing environment or resolves packages online.
A locally installed digest-pinned standalone runner container can be validated,
but remains disabled with `container_execution_unvalidated`, even with
`enable=TRUE`. These standalone container configurations have not been validated
with the SDK input and model staging contracts. Unattested legacy image options are
rejected and implicit image pulls are disabled. Python installed inside a
Rock/Armadillo platform flavour remains an ordinary supported host runtime.
GPU/model execution still requires site validation.
See [flavours and release export](deployment/README.md).

Readiness distinguishes configured, installed, validated, enabled and model-ready.
A runner YAML file alone is not readiness. Capabilities are `radiomics-cpu`,
`segmentation-cpu` (threshold or MONAI CPU), `segmentation-gpu` (MONAI/CUDA 12.4)
and `foundation-model` (frozen Pai CT or an explicit synthetic fixture). Torch CPU and
GPU variants have separate locks; neither is installed with the core. Learned
models need an explicitly verified [model bundle](DESIGN_MODEL_BUNDLES.md).
Legacy RT/WSI/learned-provider scripts remain extension code; an unprepared runner
is denied before job creation. Real Pai weights require the sample-level parity
gate described in [the pod instructions](pod/README.md); synthetic acceptance
does not establish real-model or GPU parity.

Runtime identities cover the selected capabilities and execution unit, not every
installed plugin. Compute uses the dsHPC >= 0.5.0 server-package SDK.
Set an immutable `DSHPC_RUNTIME_REVISION` for the actual compute deployment and
provide the same state/runtime environment to workers. Keep old sealed runtimes
until jobs drain; old generations without an effective snapshot must be resubmitted.

## Frozen CT model and per-site validation

`ds.imaging.foundation_model(conns)` selects historical `0.0.1a21` preprocessing:
1 mm resampling followed by clipped scaling from [-1024, 3072] to [0, 1].
Admitted tumour seeds/centroids determine the final 50-cube ROI. Only header-free
patches with fresh job pseudonyms are delegated; image headers, physical
coordinates and the patient map remain local. The encoder and logistic head
come from the separately verified, digest-pinned `fmcib/pai-ct-v1` bundle.

Administrators use `imaging_evaluation_register()` to freeze the complete roster,
outcomes, score asset, risk threshold and KM grid. Analysts select that public
protocol with `ds.imaging.auc()`, `.cox()`, `.concordance()` or `.km()`. AUC/HR/C
and their SEs are eligible for `ds.imaging.meta()` on the client. The persistent
ledger rejects changes to a registered dataset and overlapping patient rosters;
individual scores, features and outcome rows never enter these responses.
See [evaluation definitions and disclosure](EVALUATION.md) and
[SDK migration](inst/doc/sdk-migration.md).

## Deployment and disclosure

The same source release has Rock/Armadillo recipes for `resource-file`,
`resource-s3-parquet`, `radiomics-cpu` and `segmentation-gpu`. Export full source
commits and archive hashes; select approved base images by digest. Recipes are
not published or certified image tags. Local installation measurements and
untested platform/backend cases are recorded in the development report.

Use a local filesystem and one control host for SQLite/WAL. Remote workers belong
inside the site-approved trust boundary; mounts, service identity and network
isolation need platform review. Storage/cache cleanup is an administrator action
once jobs referencing old inputs have drained. Complete asset/DB backups must
remain consistent across rollback.

`DESCRIPTION` declares current assign/aggregate allowlists. Synchronize effective
Opal/Rock or Armadillo methods after upgrades. Legacy raw APIs remain fail-closed.
Metadata/counts, labels and status retain the [disclosure gates](DISCLOSURE_CONTROL.md).
Automatic table metadata inclusion joins only the manifest-declared label, never
arbitrary clinical columns. Downstream methods must apply their own patient and
repeated-query controls; coarse timing/existence signals remain.

See [NEWS and migration](NEWS.md), [admission](DESIGN_ADMISSION.md), and
[capability validation](tools/validate-capabilities.R). Integration runners fail
when a requested capability is missing and emit explicit skipped coverage for
separate live-backend jobs.

Run the bounded server suite with `Rscript tools/test-server.R` in an explicitly
prepared test environment. Any skipped assertion, warning or failure fails the
run. A host without the separate live MinIO fixture may explicitly set
`DSIMAGING_TEST_EXCLUDE=s3-minio`; that unexecuted coverage is recorded in
`DSIMAGING_TEST_REPORT` (a JSON output filename). To request live MinIO coverage,
set `DSIMAGING_RUN_MINIO_TESTS=1` and a locally available digest-pinned
`DSIMAGING_MINIO_IMAGE`. Missing requested infrastructure is an error.
