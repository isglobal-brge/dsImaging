# dsImaging 0.7.0

DataSHIELD imaging Resources, complete patient-aware admission, opaque references
and optional site-side image analysis. Images, masks, patient identifiers and
feature rows remain within the site's approved execution boundary.

## Connect a released collection

On a prepared compute profile, the data manager creates/releases a collection in
dsimaging-admin and pastes its Resource settings JSON into Opal's **Released
imaging collection** form. Filesystem paths and S3 routes belong in that Resource;
S3 keys, optional session tokens or a prepared SDK profile belong in its credential
fields. Filesystem collections need no registry mount or extra R option.

For scripted registration, `imaging_collection_resource(settings, identity, secret)`
converts the same manager output to a `resourcer` Resource. Armadillo uses the
protected descriptor helper in `inst/resources/armadillo.R`. The Resource pins one
released revision and never follows a mutable current pointer. Sparse masks,
RT/SEG references, WSI companions and derived generations retain their complete
patient relations. See [collection migration](inst/doc/collection-migration.md).

## Resource core

Installing and loading dsImaging does not install Python, uv, pip packages,
Torch, models or system packages. `configure` checks bundled manifests only;
it changes no global permissions or R profiles. File/CSV resources work without
Python, dsHPC, Arrow, paws.storage or processx. Catalog operations use DBI/RSQLite.
Parquet and S3 are explicit optional adapters. Opening a resource always validates
the complete sample/patient roster, object mapping and collection seal.
Relational JSON collections do not require Arrow, including on S3. The S3 adapter
uses `paws.storage >= 0.11.0` and `paws.common >= 0.9.0` for endpoint rules,
SigV4, temporary credentials and SDK role/profile chains.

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
# Use ordinary dsBase functions, including ds.merge and ds.glm, on features.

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
that stay server-side. Assign patient ROI measurements and summarize them with dsBase.
Aerts v2 selects Energy, Compactness2 and original plus
wavelet-HLH GrayLevelNonUniformity. It is an extraction profile, not a fitted
prognostic model or proof of historical reproduction. Names containing `ibsi` do
not establish IBSI certification. Numerical tests compare independently configured
PyRadiomics; they do not independently validate PyRadiomics' feature definitions.

Reuse is for complete admitted collections. Cross-workflow per-patient reuse is
disabled to avoid a membership channel. Source masks/images bind content hashes
and object versions; corruption cannot be accepted from the staging cache.

## Administrator capabilities

Prepare runtimes once (enabled by default after validation), then expose methods for the platform trust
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
Prepared capability receipts identify imaging runtimes without a manual revision.
An optional `DSHPC_RUNTIME_REVISION` can also pin the compute deployment.
Provide the same state/runtime environment to workers. Keep old sealed runtimes
until jobs drain; old generations without an effective snapshot must be resubmitted.

## Frozen CT model and standard analysis

`ds.imaging.foundation_model(conns)` defaults to `pai_ct_research_sitk_v1`,
with native-grid float32 SimpleITK resampling, an LPS seed crop, raw-HU padding
and `(HU+1024)/3072` normalization to reproduce the released features.
Admitted tumour seeds/centroids determine the final 50-cube ROI. Only header-free
patches with fresh job pseudonyms are delegated; image headers, physical
coordinates and the patient map remain local. The encoder and logistic head
come from the separately verified, digest-pinned `fmcib/pai-ct-v1` bundle.

Assign the frozen model output with `run$assign("risk", columns="risk_score")`,
then join clinical data using `ds.merge` and fit ordinary dsBase/dsSurvival models.
See [evaluation examples](EVALUATION.md), [disclosure control](DISCLOSURE_CONTROL.md)
and [migration](inst/doc/plug-and-play-migration.md).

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
run. A host without the separate live S3 fixture may explicitly set
`DSIMAGING_TEST_EXCLUDE=s3-live`; that unexecuted coverage is recorded in
`DSIMAGING_TEST_REPORT` (a JSON output filename). To request live S3 coverage,
set `DSIMAGING_S3_TEST_CONFIG` to a protected JSON configuration containing
endpoint, region, bucket, access_key and secret_key. The test uses and removes
only a random scratch prefix; it never creates or stops the service.
