# Module: Runner Registration
# Administrators register runners explicitly after prepare(); optional compute
# can also register lazily after its capability gate.
# dsHPC reads the YAML and executes -- it never knows about dsImaging.

#' Register dsImaging runners in DSHPC_HOME
#'
#' Writes runner YAMLs with absolute paths to the
#' dsImaging venvs and stable copies of the Python scripts.
#'
#' @keywords internal
.register_imaging_analysis_runners <- function(capabilities = NULL) {
  write_selected <- .write_runner_yaml
  .write_runner_yaml <- function(runners_dir, name, config) {
    if (!is.null(capabilities) && !.imaging_capabilities_for_runner(name) %in% capabilities)
      return(invisible(NULL))
    write_selected(runners_dir, name, config)
  }
  # Default must match dsHPC's own default (.dshpc_home in dsHPC/R/zzz.R)
  # so that runner YAMLs land where the validator looks for them.
  dshpc_home <- getOption("dshpc.home",
    getOption("default.dshpc.home", "/srv/dshpc"))
  runners_dir <- file.path(dshpc_home, "runners")
  if (.imaging_runner_path_is_symlink(runners_dir)) {
    stop("dsHPC runners directory must not be a symbolic link.",
         call. = FALSE)
  }
  if (!dir.exists(runners_dir)) {
    dir.create(runners_dir, recursive = TRUE, showWarnings = FALSE,
               mode = "0770")
  }
  if (!dir.exists(runners_dir))
    stop("Cannot create dsHPC runners directory: ", runners_dir,
         call. = FALSE)
  if (file.access(runners_dir, mode = 2) != 0)
    stop("dsHPC runners directory is not writable: ", runners_dir,
         call. = FALSE)
  suppressWarnings(tryCatch(
    Sys.chmod(runners_dir, "0770", use_umask = FALSE),
    error = function(e) FALSE))
  .assert_imaging_runner_permissions(
    runners_dir, "0770", "dsHPC runners directory", directory = TRUE)

  venv_root <- .imaging_analysis_option("venv_root", "/var/lib/dsimaging/venvs")
  scripts_dir <- .stable_imaging_package_dir("python")
  if (!nzchar(scripts_dir) || !dir.exists(scripts_dir))
    stop("Cannot locate dsImaging Python runner scripts.", call. = FALSE)

  # MKL workaround envs needed when running torch under amd64-on-arm64 Rosetta
  # emulation; harmless on native amd64 and aarch64 hosts.
  rosetta_mkl_env <- list(
    MKL_SERVICE_FORCE_INTEL = "0",
    MKL_THREADING_LAYER = "GNU",
    DSIMAGING_WORKER_CONTEXT_DIR = .imaging_worker_context_dir(),
    DSIMAGING_CREDENTIALS_PATH = .imaging_credentials_path()
  )
  model_env <- c(rosetta_mkl_env, list(
    DSIMAGING_MODELS = .models_dir(),
    DSIMAGING_MODEL_REGISTRY = .model_registry_path()
  ))

  # PyRadiomics extraction runner
  .write_runner_yaml(runners_dir, "pyradiomics_extract", .with_container(list(
    name = "pyradiomics_extract",
    plane = "artifact",
    resource_class = "cpu_heavy",
    resources = list(
      memory_mb = 6144L,
      cpu_slots = 2L,
      max_concurrent = 1L,
      concurrency_group = "pyradiomics_cpu",
      oom_cooldown_secs = 120L
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_extract.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}",
      "--settings", "{settings_file}"
    ),
    timeout_secs = 3600L,
    env = rosetta_mkl_env,
    allowed_params = c("settings_file", "mask_asset", "image_asset",
                        "dataset_id", "worker_context", "label_channel", "force2D", "settings_sha256",
                        "profile_name", "bin_width", "feature_classes",
                        "name", "normalize", "resampled_spacing", "image_types",
                        "selected_features", "image", "mask", "sample_id",
                        "generation_id")
  ), "pyradiomics_extract", list(
    "-m", "dsimaging_extract",
    "--input", "{input_dir}",
    "--output", "{output_dir}",
    "--settings", "{settings_file}"
  )))

  # TotalSegmentator runner
  .write_runner_yaml(runners_dir, "totalsegmentator_infer", .with_container(list(
    name = "totalsegmentator_infer",
    plane = "artifact",
    resource_class = "gpu_optional",
    resources = list(
      memory_mb = 8192L,
      cpu_slots = 4L,
      optional_gpus = 1L,
      max_concurrent = 1L,
      concurrency_group = "segmentation_heavy"
    ),
    command = "python",
    python = file.path(venv_root, "seg_totalseg", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_seg_totalseg.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}",
      "--task", "{task}"
    ),
    timeout_secs = 7200L,
    env = model_env,
    allowed_params = c("task", "fast", "roi_subset", "statistics",
                        "dataset_id", "worker_context", "image_asset", "provider",
                        "image", "sample_id", "generation_id")
  ), "totalsegmentator_infer", list(
    "-m", "dsimaging_seg_totalseg",
    "--input", "{input_dir}",
    "--output", "{output_dir}",
    "--task", "{task}"
  )))

  # LungMask runner
  .write_runner_yaml(runners_dir, "lungmask_infer", .with_container(list(
    name = "lungmask_infer",
    plane = "artifact",
    resource_class = "cpu_heavy",
    resources = list(
      memory_mb = 8192L,
      cpu_slots = 6L,
      optional_gpus = 1L,
      max_concurrent = 1L,
      concurrency_group = "torch_cpu_heavy",
      oom_cooldown_secs = 1800L
    ),
    command = "python",
    python = file.path(venv_root, "seg_lungmask", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_seg_lungmask.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}",
      "--model", "{model_name}"
    ),
    timeout_secs = 3600L,
    env = model_env,
    allowed_params = c("model_name", "image_asset", "provider",
                        "dataset_id", "worker_context", "image", "sample_id", "generation_id")
  ), "lungmask_infer", list(
    "-m", "dsimaging_seg_lungmask",
    "--input", "{input_dir}",
    "--output", "{output_dir}",
    "--model", "{model_name}"
  )))

  # Lightweight CT threshold segmentation runner. It reuses the PyRadiomics
  # environment because that already carries SimpleITK and NumPy.
  .write_runner_yaml(runners_dir, "ct_lung_threshold", .with_container(list(
    name = "ct_lung_threshold",
    plane = "artifact",
    resource_class = "cpu",
    resources = list(
      memory_mb = 1024L,
      cpu_slots = 1L,
      max_concurrent = 4L,
      concurrency_group = "ct_simple"
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_seg_ct_threshold.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}",
      "--threshold", "{threshold}",
      "--max-components", "{max_components}",
      "--min-voxels", "{min_voxels}"
    ),
    timeout_secs = 900L,
    env = rosetta_mkl_env,
    allowed_params = c("threshold", "max_components", "min_voxels",
                        "dataset_id", "worker_context", "image_asset", "provider",
                        "image", "sample_id", "generation_id")
  ), "ct_lung_threshold", list(
    "-m", "dsimaging_seg_ct_threshold",
    "--input", "{input_dir}",
    "--output", "{output_dir}",
    "--threshold", "{threshold}",
    "--max-components", "{max_components}",
    "--min-voxels", "{min_voxels}"
  )))

  # nnU-Net v2 runner
  .write_runner_yaml(runners_dir, "nnunetv2_predict", .with_container(list(
    name = "nnunetv2_predict",
    plane = "artifact",
    resource_class = "gpu_optional",
    resources = list(
      memory_mb = 8192L,
      cpu_slots = 4L,
      optional_gpus = 1L,
      max_concurrent = 1L,
      concurrency_group = "segmentation_heavy"
    ),
    command = "python",
    python = file.path(venv_root, "seg_nnunetv2", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_seg_nnunet.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}",
      "--model", "{model_name}"
    ),
    timeout_secs = 7200L,
    env = model_env,
    allowed_params = c("model_name", "fold", "checkpoint", "step_size",
                        "dataset_id", "worker_context", "image_asset", "provider",
                        "image", "sample_id", "generation_id")
  ), "nnunetv2_predict", list(
    "-m", "dsimaging_seg_nnunet",
    "--input", "{input_dir}",
    "--output", "{output_dir}",
    "--model", "{model_name}"
  )))

  # MONAI bundle runner
  .write_runner_yaml(runners_dir, "monai_bundle_infer", .with_container(list(
    name = "monai_bundle_infer",
    plane = "artifact",
    resource_class = "gpu_optional",
    resources = list(
      memory_mb = 8192L,
      cpu_slots = 4L,
      optional_gpus = 1L,
      max_concurrent = 1L,
      concurrency_group = "segmentation_heavy"
    ),
    command = "python",
    python = file.path(venv_root, "seg_monai", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_seg_monai.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}",
      "--bundle", "{bundle_name}"
    ),
    timeout_secs = 7200L,
    env = model_env,
    allowed_params = c("bundle_name", "device",
                        "dataset_id", "worker_context", "image_asset", "provider",
                        "image", "sample_id", "generation_id")
  ), "monai_bundle_infer", list(
    "-m", "dsimaging_seg_monai",
    "--input", "{input_dir}",
    "--output", "{output_dir}",
    "--bundle", "{bundle_name}"
  )))

  # Exact single-file DICOM conversion. Multi-file series remain fail-closed
  # until their complete slice roster can be preserved by the worker contract.
  .write_runner_yaml(runners_dir, "dicom_convert", .with_container(list(
    name = "dicom_convert",
    plane = "artifact",
    resource_class = "cpu",
    resources = list(
      memory_mb = 2048L,
      cpu_slots = 1L,
      max_concurrent = 2L,
      concurrency_group = "imaging_io"
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_dicom_convert.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}"
    ),
    timeout_secs = 3600L,
    env = rosetta_mkl_env,
    allowed_params = c("dataset_id", "worker_context", "dicom_asset", "dicom_root",
                        "image_asset", "converter")
  ), "dicom_convert", list(
    "-m", "dsimaging_dicom_convert",
    "--input", "{input_dir}",
    "--output", "{output_dir}"
  )))

  # General image preprocessing: resampling, normalization, intensity clamping,
  # and numeric pixel type conversion. Reuses the SimpleITK radiomics env.
  .write_runner_yaml(runners_dir, "dsimaging_image_preprocess", .with_container(list(
    name = "dsimaging_image_preprocess",
    plane = "artifact",
    resource_class = "cpu",
    resources = list(
      memory_mb = 4096L,
      cpu_slots = 2L,
      max_concurrent = 2L,
      concurrency_group = "imaging_cpu"
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_preprocess.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}",
      "--operations", "{operations}"
    ),
    timeout_secs = 3600L,
    env = rosetta_mkl_env,
    allowed_params = c("dataset_id", "worker_context", "image_asset", "image_root",
                        "operations", "spacing", "resampled_spacing",
                        "lower", "upper")
  ), "dsimaging_image_preprocess", list(
    "-m", "dsimaging_preprocess",
    "--input", "{input_dir}",
    "--output", "{output_dir}",
    "--operations", "{operations}"
  )))

  # Mask/ROI operations: label selection, binarization, morphology,
  # connected-components, pairwise set ops, and image-space resampling.
  .write_runner_yaml(runners_dir, "mask_ops", .with_container(list(
    name = "mask_ops",
    plane = "artifact",
    resource_class = "cpu",
    resources = list(
      memory_mb = 2048L,
      cpu_slots = 1L,
      max_concurrent = 4L,
      concurrency_group = "mask_ops"
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_mask_ops.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}",
      "--operation", "{operation}"
    ),
    timeout_secs = 1800L,
    env = rosetta_mkl_env,
    allowed_params = c("dataset_id", "worker_context", "mask_asset", "mask", "mask_b_asset",
                        "mask_b", "reference_asset", "reference_image",
                        "operation", "threshold", "threshold_b", "label",
                        "labels", "mode", "radius", "min_voxels",
                        "max_components")
  ), "mask_ops", list(
    "-m", "dsimaging_mask_ops",
    "--input", "{input_dir}",
    "--output", "{output_dir}",
    "--operation", "{operation}"
  )))

  # QC metrics. The output table stays server-side until published as an asset.
  .write_runner_yaml(runners_dir, "imaging_qc_metrics", .with_container(list(
    name = "imaging_qc_metrics",
    plane = "artifact",
    resource_class = "cpu",
    resources = list(
      memory_mb = 2048L,
      cpu_slots = 1L,
      max_concurrent = 4L,
      concurrency_group = "imaging_qc"
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_qc_metrics.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}"
    ),
    timeout_secs = 1800L,
    env = rosetta_mkl_env,
    allowed_params = c("dataset_id", "worker_context", "image_asset", "image_root",
                        "mask_asset", "mask_root")
  ), "imaging_qc_metrics", list(
    "-m", "dsimaging_qc_metrics",
    "--input", "{input_dir}",
    "--output", "{output_dir}"
  )))

  # RTSTRUCT and DICOM SEG conversion into reusable mask assets.
  .write_runner_yaml(runners_dir, "rt_convert", .with_container(list(
    name = "rt_convert",
    plane = "artifact",
    resource_class = "cpu",
    resources = list(
      memory_mb = 4096L,
      cpu_slots = 2L,
      max_concurrent = 2L,
      concurrency_group = "imaging_rt"
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_rt_convert.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}"
    ),
    timeout_secs = 3600L,
    env = rosetta_mkl_env,
    allowed_params = c("dataset_id", "worker_context", "rt_asset", "rt_struct_asset",
                        "rt_root", "rt_file", "dicom_asset", "dicom_root",
                        "reference_asset", "reference_image", "image_asset",
                        "rois", "segment_numbers")
  ), "rt_convert", list(
    "-m", "dsimaging_rt_convert",
    "--input", "{input_dir}",
    "--output", "{output_dir}"
  )))

  # RTDOSE and RTPLAN summaries with optional dose-in-mask metrics.
  .write_runner_yaml(runners_dir, "rt_dose_plan", .with_container(list(
    name = "rt_dose_plan",
    plane = "artifact",
    resource_class = "cpu",
    resources = list(
      memory_mb = 4096L,
      cpu_slots = 2L,
      max_concurrent = 2L,
      concurrency_group = "imaging_rt"
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_rt_dose.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}"
    ),
    timeout_secs = 3600L,
    env = rosetta_mkl_env,
    allowed_params = c("dataset_id", "worker_context", "dose_asset", "dose_file",
                        "dose_root", "plan_asset", "plan_file",
                        "plan_root", "mask_asset", "mask_root", "mask_assets",
                        "roi_labels", "mask_labels")
  ), "rt_dose_plan", list(
    "-m", "dsimaging_rt_dose",
    "--input", "{input_dir}",
    "--output", "{output_dir}"
  )))

  # Non-disclosive QC visual thumbnails and overlays.
  .write_runner_yaml(runners_dir, "imaging_qc_visuals", .with_container(list(
    name = "imaging_qc_visuals",
    plane = "artifact",
    resource_class = "cpu",
    resources = list(
      memory_mb = 2048L,
      cpu_slots = 1L,
      max_concurrent = 4L,
      concurrency_group = "imaging_qc"
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_qc_visuals.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}"
    ),
    timeout_secs = 1800L,
    env = rosetta_mkl_env,
    allowed_params = c("dataset_id", "worker_context", "image_asset", "image_root",
                        "mask_asset", "mask_root", "max_size", "max_tiles")
  ), "imaging_qc_visuals", list(
    "-m", "dsimaging_qc_visuals",
    "--input", "{input_dir}",
    "--output", "{output_dir}"
  )))

  # Spatial operations: registration, crop, resampling, N4 bias correction.
  .write_runner_yaml(runners_dir, "image_spatial", .with_container(list(
    name = "image_spatial",
    plane = "artifact",
    resource_class = "cpu_heavy",
    resources = list(
      memory_mb = 6144L,
      cpu_slots = 4L,
      max_concurrent = 2L,
      concurrency_group = "imaging_cpu"
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_spatial.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}",
      "--operations", "{operations}"
    ),
    timeout_secs = 7200L,
    env = rosetta_mkl_env,
    allowed_params = c("dataset_id", "worker_context", "image_asset", "image_root",
                        "mask_asset", "mask_root", "reference_asset",
                        "reference_image", "operations", "spacing",
                        "crop_size")
  ), "image_spatial", list(
    "-m", "dsimaging_spatial",
    "--input", "{input_dir}",
    "--output", "{output_dir}",
    "--operations", "{operations}"
  )))

  # Basic WSI/pathology tiling with OpenSlide when available and Pillow fallback.
  .write_runner_yaml(runners_dir, "wsi_tile", .with_container(list(
    name = "wsi_tile",
    plane = "artifact",
    resource_class = "cpu_heavy",
    resources = list(
      memory_mb = 4096L,
      cpu_slots = 2L,
      max_concurrent = 2L,
      concurrency_group = "pathology_io"
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_wsi_tile.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}"
    ),
    timeout_secs = 7200L,
    env = rosetta_mkl_env,
    allowed_params = c("dataset_id", "worker_context", "wsi_asset", "wsi_root",
                        "tile_size", "stride", "max_tiles",
                        "tissue_threshold", "write_tiles")
  ), "wsi_tile", list(
    "-m", "dsimaging_wsi_tile",
    "--input", "{input_dir}",
    "--output", "{output_dir}"
  )))

  # Deterministic image embeddings table; can run locally or on external HPC.
  .write_runner_yaml(runners_dir, "image_embeddings", .with_container(list(
    name = "image_embeddings",
    plane = "artifact",
    resource_class = "gpu_optional",
    resources = list(
      memory_mb = 4096L,
      cpu_slots = 2L,
      optional_gpus = 1L,
      max_concurrent = 2L,
      concurrency_group = "image_embeddings"
    ),
    command = "python",
    python = file.path(venv_root, "radiomics", "bin", "python"),
    args_template = list(
      file.path(scripts_dir, "dsimaging_embeddings.py"),
      "--input", "{input_dir}",
      "--output", "{output_dir}"
    ),
    timeout_secs = 3600L,
    env = rosetta_mkl_env,
    allowed_params = c("dataset_id", "worker_context", "image_asset", "image_root",
                        "model", "bins")
  ), "image_embeddings", list(
    "-m", "dsimaging_embeddings",
    "--input", "{input_dir}",
    "--output", "{output_dir}"
  )))
}

#' Materialise bundled runtime files outside the package install directory
#'
#' Runner job specs can outlive an R package reinstall. They must therefore not
#' point directly into `/usr/local/lib/R/site-library/dsImaging` or an install
#' `00LOCK` directory. Files are copied into a content-addressed stable runtime
#' directory and never overwritten in place.
#'
#' @keywords internal
.stable_imaging_package_dir <- function(kind, filenames = NULL) {
  source_dir <- system.file(kind, package = "dsImaging")
  if (!nzchar(source_dir) || !dir.exists(source_dir))
    return(source_dir)

  files <- list.files(source_dir, recursive = TRUE, all.files = FALSE,
    full.names = TRUE, no.. = TRUE)
  files <- files[file.info(files)$isdir %in% FALSE]
  if (!is.null(filenames)) files <- files[basename(files) %in% filenames]
  if (length(files) == 0) return(source_dir)

  rel <- sub(paste0("^", normalizePath(source_dir, winslash = "/", mustWork = TRUE),
                    "/?"),
    "", normalizePath(files, winslash = "/", mustWork = TRUE))
  hashes <- vapply(files, digest::digest, character(1), file = TRUE,
    algo = "sha256")
  signature <- digest::digest(paste(rel, hashes, sep = "=", collapse = "\n"),
    algo = "sha256", serialize = FALSE)

  root <- file.path(.imaging_analysis_home(), "runtime", kind, signature)
  marker <- file.path(root, ".complete")
  if (.imaging_runner_path_is_symlink(root)) {
    stop("dsImaging runtime directory must not be a symbolic link.",
         call. = FALSE)
  }
  if (file.exists(marker)) {
    suppressWarnings(tryCatch(
      Sys.chmod(root, "0770", use_umask = FALSE),
      error = function(e) FALSE))
    .assert_imaging_runner_permissions(
      root, "0770", "dsImaging runtime directory", directory = TRUE)
    return(root)
  }

  tmp <- paste0(root, ".tmp.", Sys.getpid())
  unlink(tmp, recursive = TRUE, force = TRUE)
  dir.create(tmp, recursive = TRUE, showWarnings = FALSE)
  if (!dir.exists(tmp)) return(source_dir)

  ok <- TRUE
  for (i in seq_along(files)) {
    dest <- file.path(tmp, rel[i])
    dir.create(dirname(dest), recursive = TRUE, showWarnings = FALSE)
    ok <- isTRUE(file.copy(files[i], dest, overwrite = TRUE,
      copy.mode = TRUE, copy.date = TRUE)) && ok
  }
  if (!ok) {
    unlink(tmp, recursive = TRUE, force = TRUE)
    return(source_dir)
  }

  dir.create(dirname(root), recursive = TRUE, showWarnings = FALSE)
  if (!file.exists(root)) {
    if (!file.rename(tmp, root)) {
      unlink(tmp, recursive = TRUE, force = TRUE)
      return(source_dir)
    }
  } else {
    unlink(tmp, recursive = TRUE, force = TRUE)
  }
  writeLines(format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"),
    marker)
  suppressWarnings(tryCatch(
    Sys.chmod(root, "0770", use_umask = FALSE),
    error = function(e) FALSE))
  .assert_imaging_runner_permissions(
    root, "0770", "dsImaging runtime directory", directory = TRUE)
  root
}

#' Add optional container metadata to a runner configuration.
#' @keywords internal
.with_container <- function(config, runner, args_template, command = "python") {
  container <- .imaging_container_config(runner, args_template, command)
  if (!is.null(container)) config$container <- container
  config
}

#' Resolve optional dsImaging container image configuration.
#' @keywords internal
.imaging_container_config <- function(runner, args_template, command = "python") {
  images <- .imaging_analysis_option("container_images", list())
  receipt <- .imaging_capability_receipt(.imaging_capabilities_for_runner(runner))
  candidates <- if (!is.null(receipt$container)) list(receipt$container) else list()
  if (is.list(images) && !is.null(images[[runner]]))
    candidates <- c(candidates, list(images[[runner]]))
  candidates <- c(candidates, list(
    .imaging_analysis_option(paste0("container_image_", runner), NULL),
    Sys.getenv(paste0("DSIMAGING_CONTAINER_IMAGE_", toupper(runner)),
      unset = ""),
    .imaging_analysis_option("container_image", NULL),
    Sys.getenv("DSIMAGING_CONTAINER_IMAGE", unset = "")
  ))
  candidates <- vapply(candidates, function(x) {
    if (is.null(x) || length(x) == 0) return("")
    as.character(x)[1]
  }, character(1))
  image <- candidates[nzchar(candidates)]
  image <- if (length(image) > 0) image[1] else ""
  if (!nzchar(image)) return(NULL)
  if (!grepl("@sha256:[0-9a-fA-F]{64}$", image)) {
    stop("Clinical imaging runner containers require an immutable sha256 ",
         "image reference.", call. = FALSE)
  }
  if (is.null(receipt$container) ||
      any(candidates[nzchar(candidates)] != receipt$container)) {
    stop("Unprepared container override: use the administrator prepare() ",
         "receipt for this capability.", call. = FALSE)
  }
  if (!receipt$container_runtime %in% c("docker", "podman")) {
    stop("Prepared container runtime is unavailable.", call. = FALSE)
  }
  list(
    image = image,
    runtime = receipt$container_runtime,
    pull = "never",
    command = command,
    args_template = args_template
  )
}

#' @keywords internal
.register_radiomics_runners <- function() {
  .register_imaging_analysis_runners()
}

#' @keywords internal
.radiomics_container_config <- function(runner, args_template,
                                        command = "python") {
  .imaging_container_config(runner, args_template, command)
}

#' Write a runner YAML to DSHPC_HOME/runners/
#' @keywords internal
.write_runner_yaml <- function(runners_dir, name, config) {
  capability <- .imaging_capabilities_for_runner(name)
  receipt <- .imaging_capability_receipt(capability)
  if (!is.null(receipt$python)) config$python <- receipt$python
  definition <- tryCatch(.imaging_capability_manifest(capability, receipt$variant),
    error = function(e) NULL)
  if (!is.null(definition$variant) && name %in% unlist(definition$variant$runners)) {
    scripts <- .stable_imaging_package_dir("python",
      unlist(definition$variant$scripts, use.names = FALSE))
    config$args_template[[1L]] <- file.path(scripts, basename(config$args_template[[1L]]))
  }
  .assert_imaging_runner_permissions(
    runners_dir, "0770", "dsHPC runners directory", directory = TRUE)
  path <- file.path(runners_dir, paste0(name, ".yml"))
  if (.imaging_runner_path_is_symlink(path)) {
    stop("Runner configuration must not be a symbolic link.", call. = FALSE)
  }
  tmp <- tempfile(pattern = paste0(".", name, "-"), tmpdir = runners_dir,
                  fileext = ".yml")
  on.exit(unlink(tmp, force = TRUE), add = TRUE)
  if (requireNamespace("yaml", quietly = TRUE)) {
    writeLines(yaml::as.yaml(config), tmp)
  } else {
    writeLines(jsonlite::toJSON(config, auto_unbox = TRUE, pretty = TRUE), tmp)
  }
  suppressWarnings(tryCatch(
    Sys.chmod(tmp, "0660", use_umask = FALSE),
    error = function(e) FALSE))
  .assert_imaging_runner_permissions(
    tmp, "0660", "Temporary runner configuration")
  if (.imaging_runner_path_is_symlink(path)) {
    stop("Runner configuration must not be a symbolic link.", call. = FALSE)
  }
  if (!file.rename(tmp, path) || !file.exists(path)) {
    stop("Failed to write runner YAML: ", path, call. = FALSE)
  }
  if (.imaging_runner_path_is_symlink(path)) {
    stop("Runner configuration must not be a symbolic link.", call. = FALSE)
  }
  .assert_imaging_runner_permissions(
    path, "0660", "Runner configuration")
  invisible(path)
}

#' @keywords internal
.imaging_runner_path_is_symlink <- function(path) {
  target <- suppressWarnings(Sys.readlink(path))
  length(target) == 1L && !is.na(target) && nzchar(target)
}

#' Require a shared owner/group mode without world-writable runner state
#' @keywords internal
.assert_imaging_runner_permissions <- function(path, expected, label,
                                               directory = FALSE) {
  if (.imaging_runner_path_is_symlink(path)) {
    stop(label, " must not be a symbolic link.", call. = FALSE)
  }
  info <- tryCatch(file.info(path), error = function(e) NULL)
  if (is.null(info) || nrow(info) != 1L || is.na(info$isdir) ||
      !identical(isTRUE(info$isdir), isTRUE(directory)) ||
      is.na(info$mode)) {
    stop(label, " is unavailable.", call. = FALSE)
  }
  expected_bits <- strtoi(expected, base = 8L)
  mode_bits <- bitwAnd(as.integer(info$mode), strtoi("0777", base = 8L))
  if (bitwAnd(mode_bits, strtoi("0002", base = 8L)) != 0L) {
    stop(label, " must not be world-writable.", call. = FALSE)
  }
  if (!identical(mode_bits, expected_bits)) {
    stop(label, " must have mode ", expected, ".", call. = FALSE)
  }
  invisible(TRUE)
}
