# dsImaging Clinical Imaging Architecture

`dsImaging` is the canonical DataSHIELD package for clinical imaging data and
derived imaging artifacts. It owns imaging dataset descriptors, storage access,
asset lineage, segmentation masks, radiomics profiles, model registries, and the
domain runners needed to transform images into analysis-ready assets.

Heavy computation is not implemented as direct R calls. `dsImaging` declares
allowlisted runners and publishers; `dsHPC` owns
scheduling, quotas, containers, GPU/resource policy, external/HPC backends, and
durable execution.

## Package Boundaries

| Package | Responsibility |
| --- | --- |
| `dsHPC` | Durable job and pipeline runtime, shared scheduler state, adaptive resource limits, backend execution, container/GPU policy, result references. |
| `dsImaging` | Server-side imaging domain package: manifests, backends, catalog, masks, segmentation, radiomics, derived imaging assets, runner registration, publishers. |
| `dsImagingClient` | User-facing client DSL: dataset/catalog queries, segmenter/profile constructors, workflow submission, collection status/publish helpers. |
| dsImaging store | Optional data-store/controller layer that prepares and publishes image collections as manifest-backed datasets consumable by `dsImaging`. |
| `dsFlower` | Consumer of analysis-ready feature tables, masks, and image-derived datasets; it should not run segmentation/radiomics itself. |

Radiomics is a module inside `dsImaging`. The operational unit is the full
image analysis lifecycle: images -> masks -> features -> derived assets.

## Internal Module Layout

The package is organized around stable responsibilities:

| Module | Files | Purpose |
| --- | --- | --- |
| Storage/backends | `backend*.R`, `registry.R`, `manifest.R`, `resource_client.R`, `interface.R` | Resolve file/S3 datasets, parse manifests, expose DataSHIELD-safe dataset metadata and backend handles. |
| Asset catalog | `asset_db.R`, `assets_interface.R` | Store immutable derived assets, aliases, lineage, generations, per-sample status, derivation hashes, and content hashes. |
| Analysis options | `analysis_options.R` | Read `dsimaging.*` and `dsimaging.analysis.*` options. |
| Runner registration | `analysis_runners.R`, `inst/python/*`, `inst/runners/*` | Register segmentation/radiomics runners in `DSHPC_HOME/runners` on package load. |
| Profiles/models | `analysis_profiles.R`, `analysis_model_registry.R`, `analysis_install_models.R`, `inst/profiles/*` | Manage bundled radiomics profiles and admin-installed segmentation model metadata. |
| Orchestration | `analysis_orchestrator.R` | DataSHIELD aggregate methods for per-image collection scans, submission, status sync, publication, and mask validation. |
| Publishers | `analysis_publish_hooks.R` | dsHPC publisher hooks that register feature tables, mask roots, and per-image results as first-class imaging assets. |
| Capabilities/admin | `analysis_capabilities.R` | Health, runner, model, profile, scheduler, and admin-visible capability reporting. |

## Data Model

The durable model is content-addressed and restart-safe:

1. A dataset is described by a manifest and resolved through a backend.
2. Samples are identified by stable sample ids and content hashes.
3. Source assets are image roots, mask roots, labels, RT objects, or feature
   tables declared in the manifest.
4. Derived assets are immutable outputs such as mask roots, radiomics tables,
   embeddings, QC summaries, transformed images, and per-image artifacts.
5. A generation tracks a collection-level derivation request.
6. Generation items track per-sample status (`pending`, `claimed`, `running`,
   `completed`, `failed`) and output references.
7. Derivation hashes prevent recomputation of identical image + parameters +
   model/profile combinations.

Radiomic features are never treated as original input data for the demo path.
They are produced from image and mask assets, registered as job results, and then
published as derived feature-table assets.

## Runtime Contract (0.7.0)

Package load registers the Resource resolver and, only if dsHPC is already loaded,
its in-memory publisher closures. It creates no storage paths or runner files and
loads no optional compute package. Configure validates bundled manifests only.
Administrator prepare()/doctor() provision and validate selected locked capabilities;
submission lazily registers enabled runner definitions. See the current README,
inst/doc/reference-contract.md and deployment/README.md for the release contract.

## Compute Model

`dsImaging` never decides how the machine runs work directly. It declares:

| Field | Meaning |
| --- | --- |
| `resource_class` | CPU/GPU-oriented scheduling class. |
| `resources.memory_mb` | Expected memory envelope for adaptive scheduling. |
| `resources.cpu_slots` | CPU slot request. |
| `resources.optional_gpus` | GPU use when available, without requiring GPU in every Rock. |
| `resources.max_concurrent` | Runner-level local concurrency cap. |
| `resources.concurrency_group` | Shared pressure group, e.g. heavy torch segmenters. |
| `container` | Optional image/runtime/pull policy interpreted by dsHPC. |

The shared scheduler belongs to `dsHPC`. Multiple Rocks or R sessions on
the same scheduler home should contribute to one shared job state, not isolated
queues. External HPC units are reached through dsHPC backends and path mappings,
while `dsImaging` keeps ownership of the domain inputs/outputs and asset
publication.

## Current Analysis Capabilities

Implemented server-side capabilities:

| Capability | Status |
| --- | --- |
| Existing mask asset use | Implemented. |
| DICOM conversion | Admitted single files and complete hashed series, canonical patient/UID/geometry checks, SimpleITK, exactly one NIfTI per sample. |
| Image preprocessing | Implemented for resampling, normalization, clamping, and float32 casting. |
| Lightweight CT lung threshold segmenter | Implemented for demos/QC. |
| LungMask runner | Registered; requires Python deps/model cache. |
| TotalSegmentator runner | Registered; supports optional GPU/container execution. |
| nnU-Net v2 runner | Registered; requires admin-registered model pack. |
| MONAI bundle runner | Admitted conforming admin-installed bundle; isolated per-sample execution and exactly one geometry-checked mask. |
| RTSTRUCT and DICOM SEG conversion | Admitted mapped RTSTRUCT or binary SEG/reference series; exact patient/study/frame/SOP and voxel-grid agreement. Select SEG labels or numbers; one segment or union mask per sample, separate requests for separate segment assets. |
| RT dose/plan | Admitted mapped dose/plan pairs with labelled masks or mapped mask sets; analyst-declared public ROI vocabulary, complete private sample/ROI table, missing rows for absent regions, radiomics-equivalent ASSIGN. |
| WSI tiling | Admitted mapped self-contained slides; private per-slide JSON manifests and tiles, with bounded private fan-out. |
| QC previews | Complete sample association, at most 64 thumbnails by default (configurable 1–1024), pseudonymous filenames and private local CSV. |
| Mask/ROI operations | Implemented for label selection, binary/set operations, morphology, connected components, and resampling. |
| QC metrics | Implemented for image geometry/intensity and optional mask volumes/intensity. |
| PyRadiomics extraction | Registered with bundled IBSI/demo/Aerts profiles. |
| Per-image collection orchestration | Implemented with scan, first-batch submit, server drip-feed, status, publish. |
| Derived feature table publication | Implemented as `feature_table` assets. |
| Mask validation for downstream packages | Implemented for generation-backed masks. |
| Runner provenance | Implemented via compact runner summaries and package versions stored in derived asset provenance. |

## Required Clinical Imaging Feature Set

To become the complete imaging package, `dsImaging` should include these feature
families under one package namespace:

| Family | Required Functions |
| --- | --- |
| Dataset ingestion | File/S3 manifests, dsImaging store manifest consumption, content hash indexes, sample manifests, labels, multi-root datasets. |
| Format support | NIfTI, NRRD, MHA/MHD, DICOM series, DICOM SEG, RTSTRUCT/RTDOSE/RTPLAN references, PNG/JPEG masks for 2D workflows. |
| Preprocessing | DICOM-to-NIfTI conversion hooks, resampling, intensity normalization, clamping/windowing, float32 casting; orientation canonicalization, cropping, bias correction, and registration are extension runner targets. |
| Segmentation | Existing masks, CT threshold, LungMask, TotalSegmentator, nnU-Net, MONAI bundles, multi-label masks, ROI selection, and mask post-processing; external/custom runner registration is handled through dsHPC runner YAML. |
| Mask/ROI operations | Label selection, binary extraction, union/intersection/difference, connected components, morphology, resampling-to-image; RTSTRUCT conversion follows the exact admitted reference-series contract. |
| Radiomics | IBSI PyRadiomics profiles, lightweight demo profiles, Aerts signature profile, force-2D, selected scalar features (voxel maps are unsupported), profile registry, reproducibility metadata. |
| Derived analytics | Feature tables, embeddings, image-level QC metrics, mask volumes/shape summaries, bounded thumbnails/overlays as server-side derived assets. |
| Provenance | Content hashes, model/profile signatures, runner/container versions, lineage graph, deduplication, immutable assets and aliases. |
| DataSHIELD safety | Disclosure-safe counts, no raw sample ids unless explicitly server-side, no client-side image paths, permission-aware assets. |
| HPC integration | Runner resources, adaptive backpressure, shared scheduler, container images, optional GPU use, external backend path mapping. |
| Client workflow | Segment, extract, segment-and-extract, process collection, fire-and-forget status/publish, model install/list, capabilities, asset discovery. |

## Public API Direction

Canonical server methods:

- `imagingCapabilitiesDS()`
- `imagingInstallModelDS()`
- `imagingListModelsDS()`
- `imagingRadiomicsScanCollectionDS()`
- `imagingRadiomicsSubmitBatchDS()`
- `imagingRadiomicsCollectionStatusDS()`
- `imagingRadiomicsPublishCollectionDS()`
- `imagingSegmentationValidateMasksDS()`

The preferred analyst entry point is `ds.imaging.open()`. Its
`study$radiomics()`, `study$foundation_model()` and `study$segmentation()` plans
share `check()` → `submit()` → `wait()` → `assign()`. Assignment keeps features
and mask references on the servers. Standalone client functions remain available
for composition and compatibility:

- `ds.imaging.capabilities()`
- `ds.imaging.install_model()`
- `ds.imaging.models()`
- `ds.imaging.segmenter.ct_lung_threshold()` and the other segmenter constructors
- `ds.imaging.dicom.convert()`
- `ds.imaging.preprocess()`
- `ds.imaging.mask.operation()`
- `ds.imaging.qc.metrics()`
- `ds.imaging.segment()`
- `ds.imaging.radiomics.profile.ibsi_ct_3d()` and the other profile constructors
- `ds.imaging.radiomics.extract()`
- `ds.imaging.radiomics.segment_and_extract()`
- `ds.imaging.radiomics.process_collection()`
- `ds.imaging.radiomics.collection_status()`
- `ds.imaging.radiomics.collection_publish()`
- `ds.imaging.radiomics.features()`
- `ds.imaging.masks()`

The public API uses `imaging*DS` and `ds.imaging.*`.
See [NEWS](NEWS.md) for namespace and API migration.

## Configuration Surface

All regular configuration must be expressible as R/DataSHIELD options:

- Core: `dsimaging.registry_path`, `dsimaging.registry_backend`,
  `dsimaging.registry_uri`, `dsimaging.asset_db`, `dsimaging.data_dir`.
- Analysis: `dsimaging.analysis.home`, `dsimaging.analysis.venv_root`,
  `dsimaging.analysis.models_dir`, `dsimaging.analysis.model_registry`.
- Backpressure: `dsimaging.analysis.max_inflight`,
  `dsimaging.analysis.batch_size`.
- Containers: `dsimaging.analysis.container_images`,
  `dsimaging.analysis.container_image_<runner>`,
  `dsimaging.analysis.container_image`,
  `dsimaging.analysis.container_runtime`,
  `dsimaging.analysis.container_pull`.
- Compute runtime: `dshpc.*` options for shared scheduler state, executor
  backend, containers, GPU discovery, quotas, and path mappings.

Defaults should be adaptive and conservative. Admins should tune options, not
edit files inside containers.

## Validation Strategy

Minimum validation before a release:

1. Unit tests for manifest parsing, asset catalog, model/profile registries,
   runner registration, and option fallback.
2. Load-time smoke test verifying runner YAMLs are written to a temporary
   `dshpc.home`.
3. Python compile checks for all bundled runner scripts.
4. Package checks for `dsImaging` and `dsImagingClient`.
5. Local single-site demo using CT threshold segmentation plus PyRadiomics demo
   profile to produce a real derived `feature_table`.
6. Multi-site simulation by running the same workflow sequentially over three
   Opal/Rock sites, validating independent derived assets and combined client
   reporting.
7. External/HPC simulation with dsHPC container or external backend path
   mappings, proving that the source Rock can submit work to a scheduler unit
   that has different CPU/GPU capabilities.

## Future Extension Backlog

The current integration covers the clinical imaging core. Future extensions
that can broaden coverage without changing the public design are:

- Replace remaining radiomics-oriented internal names where doing so does not
  reduce compatibility.
- Extend the admitted binary SEG profile to additional encodings only with
  equally exact source and output association tests.
- Add an external backend demo that verifies path mapping and GPU capability
  discovery through dsHPC.
