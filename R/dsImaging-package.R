#' dsImaging: DataSHIELD Clinical Imaging Platform
#'
#' dsImaging is the server-side clinical imaging package for DataSHIELD. It
#' manages imaging dataset descriptors, storage backends, manifests, content
#' hashes, derived asset catalogs, DICOM conversion outputs, preprocessed
#' images, segmentation masks, mask/ROI operation outputs, QC metrics,
#' radiomics feature tables, and clinical imaging analysis workflows.
#'
#' Heavy computation is declared by dsImaging as allowlisted runners and is
#' executed by dsHPC, the durable HPC-capable runtime. This keeps clinical image
#' handling, mask management, radiomics, and derived imaging analytics in one
#' package while leaving queueing, containers, Slurm/external backends, and GPU
#' policy to the compute layer.
#'
#' @import R6
#' @import resourcer
#' @keywords internal
"_PACKAGE"

#' dsImaging Server Options
#'
#' @description
#' dsImaging uses R options with DataSHIELD-friendly fallbacks. Core options use
#' `dsimaging.<name>` or `default.dsimaging.<name>`. Analysis-specific options
#' additionally support `dsimaging.analysis.<name>` and
#' `default.dsimaging.analysis.<name>`.
#'
#' @section Core storage and catalog:
#' - `dsimaging.registry_path`: local YAML dataset registry path.
#' - `dsimaging.registry_backend`: `"file"` or `"s3"`.
#' - `dsimaging.registry_uri`: registry URI when not using local path.
#' - `dsimaging.asset_db`: SQLite asset catalog path.
#' - `dsimaging.data_dir`: default state directory. Defaults to
#'   `/var/lib/dsimaging`.
#'
#' @section Analysis state:
#' - `dsimaging.analysis.home`: root for model/profile analysis state.
#'   Defaults to `dsimaging.data_dir` or `/var/lib/dsimaging`.
#' - `dsimaging.analysis.venv_root`: Python env root for PyRadiomics,
#'   LungMask, TotalSegmentator, nnU-Net, and MONAI runners. Defaults to
#'   `/var/lib/dsimaging/venvs`.
#' - `dsimaging.analysis.models_dir` / `DSIMAGING_MODELS`: administrator model
#'   bundle root (default `/var/lib/dsimaging/models`).
#' - `dsimaging.analysis.model_registry`: protected bundle registry directory
#'   (default `<models>/registry`).
#' - `dsimaging.analysis.model_sources`: pinned administrator download recipes
#'   (default `<models>/sources`).
#' - `dsimaging.analysis.model_python`: existing Python 3 for bundle verification;
#'   never automatically provisions an interpreter.
#' - `dsimaging.max_inflight`: per-generation active image-analysis job cap.
#' - `dsimaging.batch_size`: server-side drip-feed batch size.
#' - `dsimaging.analysis.claim_timeout_secs`: age after which interrupted
#'   submit claims are returned to pending. Defaults to 3600 seconds.
#'
#' @section Containerized clinical imaging runners:
#' Prepared host runtimes are supported. Standalone container receipts remain
#' disabled until the SDK input/model contract is validated. Legacy overrides
#' are checked against the installed receipt; they cannot select unprepared code:
#' - `dsimaging.analysis.container_images`: named list mapping runner names to
#'   image references.
#' - `dsimaging.analysis.container_image_<runner>`: per-runner image.
#' - `dsimaging.analysis.container_image`: fallback image.
#' The prepared receipt selects the container runtime; implicit pulls are disabled.
#'
#' @section dsHPC runtime:
#' dsImaging does not run heavy work directly. Configure dsHPC with
#' `dshpc.executor_backend`, `dshpc.backend_path_mappings`,
#' `dshpc.backend_gpu_count`, and related options to choose embedded,
#' Slurm, external, or containerized execution. `dshpc.runtime_revision` is an
#' optional operator-wide SHA-256 seal. Prepared capability identities suffice
#' for default imaging derivations; dsHPC manages its own cache policy.
#'
#' @name dsimaging-options
NULL
