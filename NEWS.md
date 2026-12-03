# dsImaging 0.7.0: migration by role

* Collection status waits for all dsHPC executions to leave active states before
  publishing or reporting terminal failure. Concurrent status reads and late
  submission acknowledgements preserve committed item artifacts. Administrators
  can update the flavour without changing Resources or disclosure settings.
* Plan readiness and scientific fingerprints now cover segmentation and frozen
  foundation models. Submissions reject settings changed since preflight; saved
  study runs recover under fresh collection authorization. Derived masks remain
  opaque server-side references and feature assignment retains dsBase gates.
  Identical model content agrees across sites with different installation dates
  or mirrors; changed weights and scientific runtime settings do not.
* Radiomics plans accept newly derived mask aliases through the existing sealed
  asset workflow; existing-mask segmentation can assign those derived masks too.
* The complete data-manager tool is distributed as `dsimaging-store` 0.4.0.

* **Data manager:** regenerate Resource settings in dsImaging store 0.4.0.
  New `imaging+collection` Resources pin immutable relational releases; schema-1
  Resources remain readable. Preserve patient mappings and clinical-table keys.
* **DataSHIELD administrator:** select a prepared 0.7.0 flavour with dsHPC 0.5.0
  for compute. Register the manager's URL/credentials directly; new filesystem
  Resources need no registry mount. S3 uses Paws with separate endpoint/region
  and renewing SDK profiles. Resynchronize DESCRIPTION method allowlists and
  remove unrestricted `c`/`list` aliases. Choose shared/scoped policy deliberately;
  the asset catalogue remains shared within an authorized collection.
* **Analyst:** replace bespoke imaging evaluation with patient-table assignment,
  ordinary `ds.merge` and dsBase/dsSurvival statistics. Use open → plan → check →
  submit → wait → assign, standard `datasources`/`newobj` and combine/split/both
  summaries. Save public run references; fresh recovery reauthorizes the exact
  collection and checks scientific/runtime identities. Small cohorts remain gated.
* **Developer:** use the dsHPC typed SDK and request-v1 runners, stage immutable
  inputs without Resource credentials, and validate v2 publication against the
  exact roster. Do not reuse stale outputs or per-patient cross-workflow caches.
* **Storage rollout:** back up catalog plus artifacts, drain sealed runtimes before
  changing them, and rederive masks affected by the earlier RTSTRUCT transpose.
  Revocation does not purge active sessions, RAM or independent backups; coordinate
  those explicitly. Removed evaluation/ROI ledgers are not required for migration.
* Replaced historical tutorial front pages with precomputed analyst articles on
  pinned public samples; retained scientific suppression and capability failures.

# Plug-and-play patient tables (development 0.7.0, 2026-12-03)

* Read released collection contract 1.x directly from filesystem or S3 Resources.
  Keep schema-1 collections readable. Filesystem admission no longer needs a
  registry for new Resources; the manager's settings JSON supplies the full route.
* Preserve sparse masks, RT/SEG relations, WSI bundles and partial derived tables
  behind server-side references with the complete patient roster. Verify release
  receipts, revocation, every staged file's SHA-256/size and supplied S3 version.
* Use Paws for generic S3, including endpoint/signing-region separation, partitions,
  addressing styles, refreshing role/profile chains, temporary tokens, encryption
  and ranges. Replace vendor-specific settings, examples and live tests with S3
  equivalents. See `inst/doc/collection-migration.md` for Resource and dependency changes.
  Pending collection batches resolve storage credentials from the active Resource
  session; durable generation state retains only its locator, roster and seal.
* QC reads verified DICOM series as well as single-file images. Accept the absent
  optional DICOM series-count attribute while checking supplied counts, exact
  admitted file inventories and geometry. Add a Resource-only
  DSLite acceptance driver and analyst assign/merge/model example.

* Add independent pinned LungMask R231 and TotalSegmentator v1 capabilities,
  without changing the existing TotalSegmentator 2.4.0 runner. Label mappings,
  missing-reference rules, organ averaging and HD95 conventions are explicit.
* Add administrator IBSI digital-phantom and RIDER paired-scan controls, sample
  parity checks and bounded pod scripts. Fix RTSTRUCT rasterization in physical
  coordinates, including rectangular/rotated images; rederive old masks when
  affected by the previous x/y transpose. No new statistical release API.

* Assign radiomics, 4096-dimensional foundation embeddings/frozen risk,
  segmentation Dice/HD95, and voxel ROI measurements as ordinary patient-level
  data frames with the patient join key. Repeated scans have an explicit rule.
* Remove evaluation/ROI registration APIs, disclosure ledgers, stricter bespoke
  gates and imaging privacy profiles. Statistics use dsBase/dsSurvival.
* Add DSI default connections, newobj aliases, standard summary conveniences
  with combined/split/both results, and analyst-only end-to-end acceptance.
* Successful prepare() enables a capability by default; no manual runtime
  revision or per-study registration is needed. See migration notes.

Earlier entries below describe historical behavior superseded by this change.

# Earlier 0.7.0 development snapshots (superseded)

* Require dsHPC 0.5.0 for optional execution. Use installed request-v1 runners,
  typed immutable inputs/outputs, SDK submission, and v2 scientific validators
  with idempotent publication. External output is accepted only through dsHPC's
  signed completion verification. See `inst/doc/sdk-migration.md` before rollout.
* Add the `foundation-model` capability for frozen Pai CT embeddings and the
  released logistic head. The research SimpleITK pipeline is the server default;
  the two package API profiles and a synthetic stand-in remain explicit alternatives.
  Site-local preprocessing emits only de-identified 50-cube patches for
  delegation. Complete 4096-feature vectors and death-risk scores remain assets
  at the site. Real-weight numerical parity remains a required pod-side gate.
* Correct Pai released-feature replication with native-grid float32 SimpleITK
  resampling and the research normalization order. Preserve existing profile
  hashes for replay; upgrade dsImagingClient alongside the server for the new profile.
  Add SimpleITK to the CPU lock and repair the missing Torch wheel size.
  See `inst/doc/sdk-migration.md` and `pod/README.md` for re-preparation and
  the unchanged feature/risk parity tolerances.
* Add administrator-frozen per-site AUC with DeLong SE, Cox HR, Harrell C with
  infinitesimal-jackknife SE, and coarse fixed-grid KM summaries. New aggregate
  `imagingEvaluateDS` reauthorizes Resources and enforces a durable roster ledger,
  minimum groups/events, and invariant score/outcome/protocol checks. Refresh the
  effective DataSHIELD allowlists. No individual evaluation rows are returned.

* Correct all accepted radiomics overrides by compiling one effective settings
  document, validating with PyRadiomics, snapshotting immutable bytes at submission,
  verifying SHA-256 during execution, and recording the public settings hash in
  provenance. Administrator profile changes cannot alter already queued batches.
* Reinstate the 0.6.1 voxel profile with real PyRadiomics voxel execution, sealed
  settings, configurable kernels/batches/filters, administrator resource caps,
  and private source-aligned NIfTI `voxel_map_root` assets. The version-1 reference
  contract supports downstream server consumers; `imagingMapSummaryDS` releases
  only administrator-frozen, patient-gated ROI summaries. No maps or individual
  measurements leave the site. See `inst/doc/voxel-maps.md` for migration.
  Existing generations lacking an effective snapshot must be drained or explicitly cancelled/resubmitted;
  their historical results cannot be certified by the new parity tests.
* Installation validates only. Remove uv/Python/pip/apt downloads, global Rprofile
  writes and permission changes. Old skip-provision flags are unnecessary.
* Add explicit administrator prepare()/doctor(), hashed dependency/build locks,
  deliberate CPU/CUDA Torch variants, model-aware readiness and capability-scoped
  identity. Existing environments require prepare(..., enable=TRUE); merely
  installing a package or runner file no longer enables execution.
* Standalone runner containers may be software-validated but remain disabled
  (`container_execution_unvalidated`), including prepare(..., enable=TRUE), until
  the dsHPC adapter has a validated input/profile/staging/model mount contract.
  Unattested legacy image overrides are rejected and image pulls are disabled.
  Host Python environments inside Rock/Armadillo platform flavours are unaffected.
* Move Arrow, aws.s3, dsHPC and processx to Suggests with adapters; remove eager
  compute registration and Python fingerprints. File/CSV admission, metadata,
  source/catalog listing and complete image references need none of those extras.
  CSV mask indexes are now accepted. Optional dependencies must be installed
  explicitly; avoid dependencies=TRUE when building a minimal R library.
* Add imagingReferenceDS()/imagingResolveReference() version-1 same-site contract
  for trusted server packages. References revoke with the source handle and are
  not recoverable or transferable analyst credentials.
* Add imagingPlanCheckDS() for per-site readiness and effective scientific hashes.
  Collection status now finalises valid complete outputs before returning
  PUBLISHED/is_done=TRUE. Clients relying on ACTIVE as public success should accept
  PUBLISHED or use dsImagingClient 0.7.0 study/run objects. Old wrappers remain.
* Use the dsHPC SDK directly. Scope runtime identity to used capabilities; adding
  unrelated segmentation no longer changes radiomics reuse.
* Key S3 staging by admitted content/version, fetch exact object versions, verify
  temporary files before atomic publication, and refetch corrupt entries once.
  Existing staging paths are no longer reused; remove old caches only after jobs drain.
* Supply one-source Rock/Armadillo flavour recipes with immutable release export.
  No GPU/container certification is implied by these recipes. Foundation-model
  inference requires its separately prepared runtime and digest-pinned bundle.
* Migrate analysts to open -> radiomics plan -> check -> submit -> wait -> assign.
  Reconnect using run$reference() and fresh Resource authorization. Only the
  declared label is automatically joined. Cross-workflow per-patient reuse remains
  intentionally disabled. Refresh platform method allowlists after upgrading.
* Add an explicit server coverage runner: skipped assertions and warnings fail
  validation; excluded live-backend jobs must be declared and reported. Client
  recovery verifies the saved scientific and runtime hashes on its first status.

# dsImaging 0.6.1

* Radiomics feature tables loaded with `imagingLoadAssetDS()` (and the radiomics
  workflow loader) can be passed directly to the `dsFlower` fitting API as an R
  data frame or an Arrow table, as the specification describes. dsImaging now
  registers each exact admitted export privately (same session, authoritative
  patient roster, collection seal and declared target) so dsFlower 0.7.1 can
  admit it through the existing imaging feature-view path with the patient
  privacy unit. Modified, subset, reordered or joined copies and unrelated
  tables remain blocked, exactly as before; no table attribute is trusted.
* Export admission preserves the exact row order while normalizing container
  representation and incidental attributes, so a lossless Parquet/Arrow round
  trip is recognised as the same admitted table and reordered copies are rejected.

# dsImaging 0.6.0

* Replace segmentation installation markers and first-use downloads with
  administrator-registered model bundles. Manifests record provider/task,
  upstream version, source/licence/download metadata and every file's size and
  SHA-256; the protected registry pins the manifest digest separately.
* Administrator installation downloads a complete set of pinned files and
  verifies it before registration. LungMask includes fused fill weights;
  audited TotalSegmentator profiles include task, crop and auxiliary models;
  nnU-Net and MONAI include their inference configuration and checkpoints.
* Resolve learned models by verified local paths and enforce offline provider
  execution. Missing registration, files or hashes, changed manifests and
  incompatible provider versions fail closed before inference. Legacy
  `.installed` markers confer no readiness.
* Capabilities/model status expose provider, task, readiness and manifest
  SHA-256 without paths. Synthetic provider fixtures cover integrity failures,
  complete installation, explicit paths, offline guards and public listings.

# dsImaging 0.5.0

* Admit binary DICOM SEG voxels through `rt_convert` with exact mapped reference
  series, patient/study/frame/SOP and per-frame grid checks. Select segment
  labels or numbers for individual masks or unions, retaining one mask/sample.
* Admit labelled dose ROIs from one mapped mask or a set of masks. The analyst
  declares public ROI names and integer values; absent labels retain missing
  measurement rows with zero voxels. Publication and authorized ASSIGN bind
  the full sample/ROI table to that schema and the sealed patient roster.
  Individual dose values and mask bytes remain server-side.
* Admit complete multi-slice DICOM, RTSTRUCT, RTDOSE/RTPLAN, whole-slide tiling
  and conforming administrator-installed MONAI bundles through the DataSHIELD
  surface. Secondary source maps and every series file are bound to the sealed
  sample/patient roster, sizes and SHA-256. Ambiguous or incomplete inputs fail.
* Publish one mask per sample for RT/MONAI, a controlled per-ROI dose table,
  and private per-slide tile manifests and bodies. Public workflow/catalogue
  responses expose no raw rows, paths or fan-out. Patient thresholds count
  distinct canonical patients throughout.
* Add QC `max_tiles` (default 64, range 1–1024), alongside `max_size` (default
  192). Account for omitted thumbnails in the complete output map; keep the
  unchanged local CSV and pseudonymous thumbnails server-side.
* Preserve `aerts_signature_v1.yaml` byte-for-byte and describe it as
  Aerts-inspired. Add `aerts_signature_v2` with the published Energy,
  Compactness2 and original/wavelet-HLH GLRLM GrayLevelNonUniformity selection,
  retaining the historical PyRadiomics settings.
* Correct worker manifest asset-name comparison so real authorized workflow
  submissions accept their exact maps. Synthetic admission, publication,
  disclosure, QC and profile tests cover these contracts. No historical demo
  was rerun.

# dsImaging 0.4.0

* Every collection or direct derivation now has one durable, public dsHPC
  tracking root. Per-image fan-out remains private and is absent from the
  public queue, including its exact cardinality and progress.
* Complete disclosure-validated imaging assets can be published behind a
  `server_reusable` output and resolved later by trusted server packages from
  an opaque dsHPC reference. Paths, bytes, credentials, provider references,
  and execution-job identifiers do not enter the analyst workspace.
* Direct workflow submission uses an idempotent primary execution under the
  logical root, and repeated reuse validates an already sealed output instead
  of republishing it. The immutable derivation hash is passed to dsHPC as the
  active/completed-reuse fingerprint. Failed attempts remain retryable.
* Reusable derivation identity now includes dsHPC's operator-sealed runtime
  revision. An absent or changed revision fails closed, preventing stale reuse
  after Python, container, remote runtime, or model-weight replacement.
* A collection workflow can be rebound in a new session by its tracking id
  only after an imaging handle reauthorizes the exact dataset and immutable
  collection seal. The id alone does not grant access to generation state or
  data.

# dsImaging 0.3.8

* Opaque imaging feature views can now join a normal server-side clinical table
  by the sealed patient roster before dsFlower consumes it. Missing, duplicate,
  malformed, and out-of-roster clinical keys are totalised without exposing a
  membership oracle, while sample and patient identifiers remain
  server-authoritative and unavailable as model features.
* Detached dsHPC imaging workers now inherit the exact analysis environment,
  registry, asset-catalog, and credential-file configuration selected by the
  node, including environment-backed deployments.
* SQLite asset-catalog connections now establish their busy timeout before WAL
  negotiation and close partial connections on failure, avoiding transient
  lock errors between collection workers and status/publication calls.

# dsImaging 0.3.7

* Armadillo imaging Resources now carry a strict
  `dsimaging-dataset:<dataset_id>` locator in `format`, while their backing URL
  remains an inert Armadillo marker. These Resources resolve only through the
  administrator-managed dataset registry; the marker URL, transport JWT, and
  credential-shaped fields are discarded after resolution. Direct
  `imaging+dataset://` Resources remain available for Opal and DSLite.
* Imaging submissions now consume the active dsHPC execution-unit Resource and
  persist the same sealed selection through collection generations, drip-feed
  jobs, and direct workflows. With no selection they pin the server default.
* Per-image and collection derivation identities include the execution-unit
  snapshot, preventing cross-unit artifact reuse after a backend change.
* Workflow status now uses dsHPC's trusted exact-label internal status contract
  instead of an analyst-facing expression boundary.
* Collection generations now pin and revalidate the radiomics-profile
  signature and the complete ordered mask hash map before every initial or
  drip-feed child, including a post-stage mask integrity check.
* Direct radiomics, segmentation, chained, and generic asset workflows pass the
  same captured unit snapshot to submission and bind reusable identities to it.
* Imaging initialization now accepts only the Resource client resolved by the
  DataSHIELD platform, so a raw in-session descriptor cannot bypass the
  Resource authorization enforced by Opal or Armadillo.

# dsImaging 0.3.6

* Private handles, workflows, feature views, export taint, and asset grants now
  live in locked session-owned state. Session teardown releases their private
  resources without explicit destroy, and destroying an imaging handle also
  invalidates its dependent feature views.
* Added an opaque, session-bound feature view for dsFlower. It binds a complete
  feature table to the admitted collection seal and exact sample-to-patient
  roster without placing the table or patient mapping in the DataSHIELD
  workspace. Public multi-column selections use a scalar encoded transport so
  they remain compatible with the strict expression boundary. Legacy raw
  feature-table loading remains available, but marks the session so the table
  cannot be laundered through a subset or copy into dsFlower.
* Collection downloads now carry and use exact S3 object VersionIds for images
  and masks. Worker maps, caches, radiomics, segmentation chains, and derived
  asset identities include the resolved source asset and exact mask map, so an
  alias change or object replacement cannot reuse stale output.
* Mask assets use their own validated sample index even when their storage root
  is identical to the image root; catalog aliases are resolved through the
  exact output manifest and admitted roster.
* Public label distributions include every operator-approved level before the
  disclosure threshold is applied; an unobserved approved level therefore
  suppresses the complete distribution instead of revealing a zero.
* TIFF images and masks are supported by the SimpleITK/PyRadiomics collection
  path. NRRD and MHA remain supported only when self-contained; detached MHD,
  NRRD/MHA sidecars, multi-file DICOM, and WSI inputs fail before processing.

# dsImaging 0.3.5

* Derived assets, aliases, fingerprints, sample manifests, and reusable
  generations are now bound to the immutable collection seal. Identical
  dataset names in independently published collections cannot share results or
  lineage, and unsealed legacy assets remain private.
* Label distributions require an operator-approved finite public vocabulary;
  undeclared values and labels equal to sample or patient identifiers fail
  closed. Published feature tables likewise require safe, exact public column
  names before they can be loaded into an analysis session.
* The imaging preprocessing runner now uses the namespaced physical identifier
  `dsimaging_image_preprocess`, avoiding collision with dsHPC built-ins. Worker
  contexts explicitly carry only the credential path needed after dsHPC clears
  the inherited process environment.
* Per-image dsHPC jobs now use durable opaque correlation tokens instead of
  sample identifiers in tags. S3 staging paths and Python artifact names no
  longer retain identifiable filename prefixes, and worker progress/error logs
  do not print private sample identifiers.
* Feature-asset metadata joins and S3 operations now suppress node-local paths,
  endpoints, and backend diagnostics at the registered DataSHIELD boundary.
* Imaging `ResourceClient` objects refuse generic data-frame coercion, closing
  the path that could otherwise discard collection provenance before patient-
  level admission.
* Optional clinical runner containers now require immutable sha256 image
  references; mutable tags are rejected before runner registration.
* Administrator-key failures now use one constant diagnostic and compare
  fixed-length SHA-256 values without a short-circuiting string comparison.
* Handle and workflow destroy methods now leave an opaque retry tombstone for
  the assign transport, so a failed client-side symbol removal never destroys
  the only identity needed to finish cleanup.
* Collection runners now consume an exact snapshot-provided sample map instead
  of deriving patient identifiers from filenames or recursive directory scans.
  Source objects are size/hash verified before processing, and non-tabular
  outputs require a complete, confined per-sample artifact manifest before
  publication.
* Multi-file DICOM series, RT, WSI, and MONAI analyst-facing workflows now fail
  closed until their input and output formats provide a verified exact patient
  association. Single-file DICOM conversion uses the admitted snapshot mapping;
  QC visuals process the complete roster and always anonymize filenames.
* Collection runners retain exact item counts and per-sample identifiers only
  for server-internal full-roster orchestration. Registered analyst methods
  return coarse workflow state and an authorized opaque result asset; they do
  not return exact progress counts, generation ids, hashes, or sample ids.
* Initialized resources are represented by session-scoped opaque handles backed
  by an immutable, hash-verified collection snapshot. Patient membership and
  the configured disclosure threshold are checked before any downstream
  workflow; `dsFlower` can consume the same handle lazily without receiving
  storage credentials, object paths, or a raw descriptor.
* Registered methods now reject nested expressions, sanitize backend failures,
  and fail closed for workflow formats whose complete patient association
  cannot yet be verified.

# dsImaging 0.3.4

* File-backend datasets whose manifest declares only the documented
  `metadata.uri` field now initialize correctly: `.count_samples_from_manifest()`
  counts samples from a local absolute `metadata.uri` (previously only
  `metadata.file` and `s3://` URIs were honored, so init failed with
  "sample count is unknown").
* Fixed the worker-side drip feed crash "Drip-feed failed: $ operator is
  invalid for atomic vectors": `resolve_dataset()` now returns an explicit
  `manifest = NULL` element, so `resolved$manifest` no longer partial-matches
  `manifest_uri` and the manifest is parsed from its URI as intended. This
  unblocks server-side auto-submission of batches after the first
  (registry-resolved datasets, no analyst session attached).
* Collection workflow methods (scan, status, publish) returned exact item
  counts instead of power-of-2 bucketed values. Version 0.3.5 supersedes this
  analyst-visible behavior with coarse state and opaque authorized results.
