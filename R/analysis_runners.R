# Installed-package registration uses dsHPC 0.5.0 ownership and typed contracts.
# An incompatible unowned 0.4 runner must be drained and removed by an operator;
# registration deliberately never overwrites a different or foreign definition.
.register_imaging_analysis_runners <- function(capabilities = NULL) {
  if (!requireNamespace("dsHPC", quietly = TRUE) ||
      utils::packageVersion("dsHPC") < "0.5.0")
    stop("compute_unavailable: dsHPC >= 0.5.0 is required.", call. = FALSE)
  runners_dir <- file.path(.imaging_compute_home(), "runners")
  if (.imaging_runner_path_is_symlink(runners_dir))
    stop("dsHPC runners directory must not be a symbolic link.", call. = FALSE)
  dir.create(runners_dir, recursive = TRUE, showWarnings = FALSE, mode = "0770")
  Sys.chmod(runners_dir, "0770", use_umask = FALSE)
  scripts <- .stable_imaging_package_dir("python")
  for (name in names(.imaging_runner_definitions())) {
    capability <- .imaging_capabilities_for_runner(name)
    if (!is.null(capabilities) && !capability %in% capabilities) next
    dsHPC::register_dshpc_runner(.imaging_sdk_runner(name, scripts), overwrite = TRUE)
  }
  if (exists(".register_foundation_model_runners", mode = "function") &&
      (is.null(capabilities) || "foundation-model" %in% capabilities))
    .register_foundation_model_runners()
  invisible(TRUE)
}

.imaging_runner_definitions <- function() list(
  pyradiomics_extract = list(module = "dsimaging_extract", env = "radiomics", memory = 6144L, cpu = 2L, timeout = 3600L),
  totalsegmentator_infer = list(module = "dsimaging_seg_totalseg", env = "seg_totalseg", memory = 8192L, cpu = 4L, timeout = 7200L),
  totalsegmentator_v1_infer = list(module = "dsimaging_seg_totalseg_v1", env = "seg_totalseg_v1", memory = 16384L, cpu = 4L, timeout = 900L),
  lungmask_infer = list(module = "dsimaging_seg_lungmask", env = "seg_lungmask", memory = 8192L, cpu = 6L, timeout = 3600L),
  ct_lung_threshold = list(module = "dsimaging_seg_ct_threshold", env = "radiomics", memory = 1024L, cpu = 1L, timeout = 900L),
  nnunetv2_predict = list(module = "dsimaging_seg_nnunet", env = "seg_nnunetv2", memory = 8192L, cpu = 4L, timeout = 7200L),
  monai_bundle_infer = list(module = "dsimaging_seg_monai", env = "seg_monai", memory = 8192L, cpu = 4L, timeout = 7200L),
  dicom_convert = list(module = "dsimaging_dicom_convert", env = "radiomics", memory = 2048L, cpu = 1L, timeout = 3600L),
  dsimaging_image_preprocess = list(module = "dsimaging_preprocess", env = "radiomics", memory = 4096L, cpu = 2L, timeout = 3600L),
  mask_ops = list(module = "dsimaging_mask_ops", env = "radiomics", memory = 2048L, cpu = 1L, timeout = 1800L),
  imaging_qc_metrics = list(module = "dsimaging_qc_metrics", env = "radiomics", memory = 2048L, cpu = 1L, timeout = 1800L),
  rt_convert = list(module = "dsimaging_rt_convert", env = "radiomics", memory = 4096L, cpu = 2L, timeout = 3600L),
  rt_dose_plan = list(module = "dsimaging_rt_dose", env = "radiomics", memory = 4096L, cpu = 2L, timeout = 3600L),
  imaging_qc_visuals = list(module = "dsimaging_qc_visuals", env = "radiomics", memory = 2048L, cpu = 1L, timeout = 1800L),
  image_spatial = list(module = "dsimaging_spatial", env = "radiomics", memory = 6144L, cpu = 4L, timeout = 7200L),
  wsi_tile = list(module = "dsimaging_wsi_tile", env = "radiomics", memory = 4096L, cpu = 2L, timeout = 3600L),
  image_embeddings = list(module = "dsimaging_embeddings", env = "radiomics", memory = 4096L, cpu = 2L, timeout = 3600L)
)

.imaging_sdk_output_contract <- function() list(
  inventory = dsHPC::ds_output("dsimaging_inventory.json", "json", "dsimaging_inventory_v1"),
  payload = dsHPC::ds_output("dsimaging_payload.tar", "imaging_archive", "dsimaging_payload_v1")
)

# Nested profile settings and vectors use the explicit private cohort archive.
# Scalars here are independently checked by the SDK as well as the domain API.
.imaging_sdk_param_contract <- function(runner) {
  number <- function(min, max) dsHPC::ds_param("number", required = FALSE, min = min, max = max)
  integer <- function(min, max) dsHPC::ds_param("integer", required = FALSE, min = min, max = max)
  boolean <- function() dsHPC::ds_param("boolean", required = FALSE)
  string <- function(enum = NULL) dsHPC::ds_param("string", required = FALSE, enum = enum, max_length = 1024L)
  common <- list(threshold = number(-1e12, 1e12), threshold_b = number(-1e12, 1e12),
    max_components = integer(1, 1e6), min_voxels = integer(1, 1e12),
    lower = number(-1e12, 1e12), upper = number(-1e12, 1e12), radius = integer(0, 10000),
    max_size = integer(16, 4096), max_tiles = integer(1, if (runner == "wsi_tile") 100000 else 1024),
    bins = integer(2, 4096), tile_size = integer(16, 4096), stride = integer(1, 4096),
    tissue_threshold = number(0, 1), bin_width = number(.Machine$double.eps, 1e12),
    label = integer(0, 1e9), label_channel = integer(0, 1e9), force2D = boolean(),
    normalize = boolean(), fast = boolean(), statistics = boolean(), write_tiles = boolean(),
    operation = string(c("binarize", "label_select", "connected_components", "morphology",
      "union", "intersection", "difference", "resample_to_image")),
    task = string(), model_name = string(), bundle_name = string(), device = string(c("cpu", "cuda")),
    model = string("intensity_histogram"), step_size = number(.Machine$double.eps, 1),
    fold = integer(0, 100), checkpoint = string(), operations = string(), spacing = string(),
    crop_size = string(), mode = string(), labels = string(), roi_subset = string())
  if (runner == "pyradiomics_extract") common$profile_name <- string(list_imaging_radiomics_profiles())
  if (runner == "ct_lung_threshold") common$threshold <- number(-4096, 4096)
  if (runner == "totalsegmentator_v1_infer") {
    common$device <- string(c("auto", "cpu", "gpu"))
    common$task <- string("total")
    common$nr_thr_resamp <- integer(1, .Machine$integer.max)
    common$nr_thr_saving <- integer(1, .Machine$integer.max)
    common$force_split <- boolean()
  }
  if (runner == "lungmask_infer") {
    common$model <- string(c("R231", "LTRCLobes", "LTRCLobes_R231", "R231CovidWeb"))
    common$model_name <- common$model
    common$batch_size <- integer(1, 2147483647)
    common$force_cpu <- boolean()
    common$volume_postprocessing <- boolean()
    common$tqdm_disable <- boolean()
  }
  if (runner == "imaging_qc_metrics") {
    common$label_map <- dsHPC::ds_param("string", required = FALSE, max_length = 65536L)
    common$absent_reference <- string(c("missing", "empty", "error"))
    common$hd95 <- string(c("pooled", "max_directed"))
    common$aggregate <- string(c("available", "complete"))
  }
  common
}

.imaging_sdk_runner <- function(name, scripts = .stable_imaging_package_dir("python")) {
  definition <- .imaging_runner_definitions()[[name]]
  if (is.null(definition)) stop("Unsupported imaging runner.", call. = FALSE)
  if (name == "pyradiomics_extract") {
    limits <- .imaging_voxel_limits()
    definition$memory <- limits$memory_mb
    definition$timeout <- limits$timeout_secs
  }
  receipt <- .imaging_capability_receipt(.imaging_capabilities_for_runner(name))
  python <- receipt$python %||% file.path(.imaging_analysis_option("venv_root",
    "/var/lib/dsimaging/venvs"), definition$env, "bin", "python")
  args <- c(file.path(scripts, "dsimaging_request.py"), "--module", definition$module,
    "--request", "{request_file}", "--output", "{output_dir}")
  extra_resources <- switch(name,
    pyradiomics_extract = list(max_concurrent = 1L, concurrency_group = "pyradiomics_cpu", oom_cooldown_secs = 120L),
    lungmask_infer = list(max_concurrent = 1L, concurrency_group = "torch_cpu_heavy", oom_cooldown_secs = 1800L, optional_gpus = 1L),
    totalsegmentator_v1_infer = list(max_concurrent = 1L, concurrency_group = "torch_cpu_heavy", oom_cooldown_secs = 1800L, optional_gpus = 1L),
    ct_lung_threshold = list(max_concurrent = 4L, concurrency_group = "ct_simple"),
    mask_ops = list(max_concurrent = 4L, concurrency_group = "mask_ops"),
    imaging_qc_metrics = list(max_concurrent = 4L, concurrency_group = "imaging_qc"),
    imaging_qc_visuals = list(max_concurrent = 4L, concurrency_group = "imaging_qc"),
    rt_convert = list(max_concurrent = 2L, concurrency_group = "imaging_rt"),
    rt_dose_plan = list(max_concurrent = 2L, concurrency_group = "imaging_rt"),
    image_embeddings = list(max_concurrent = 2L, concurrency_group = "imaging_cpu", optional_gpus = 1L),
    list(max_concurrent = 2L, concurrency_group = "imaging_cpu"))
  runner <- dsHPC::ds_runner(name, command = python, args = args,
    params = .imaging_sdk_param_contract(name),
    inputs = list(cohort = dsHPC::ds_input("imaging_cohort"),
      previous = dsHPC::ds_input("imaging_archive", file = "dsimaging_payload.tar", required = FALSE),
      previous_inventory = dsHPC::ds_input("json", file = "dsimaging_inventory.json", required = FALSE)),
    outputs = .imaging_sdk_output_contract(), resources = c(list(
      memory_mb = definition$memory, cpu_slots = definition$cpu), extra_resources), timeout_secs = definition$timeout,
    env = list(MKL_SERVICE_FORCE_INTEL = "0", MKL_THREADING_LAYER = "GNU"))
  if (name == "pyradiomics_extract") runner$env <- c(runner$env, list(
    OPENBLAS_NUM_THREADS = "2",
    OMP_NUM_THREADS = "2", MKL_NUM_THREADS = "2"))
  container <- .imaging_container_config(name, c("-m", "dsimaging_request",
    "--module", definition$module, "--request", "{request_file}", "--output", "{output_dir}"))
  if (!is.null(container)) runner$container <- container
  runner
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
  # Python import caches are mutable execution by-products, not installed
  # scientific code; they must never change the runtime's content identity.
  files <- files[!grepl("(^|/)__pycache__(/|$)|[.]py[co]$", files)]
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

#' Compatibility helper for administrator code; registration is SDK-owned.
#' @keywords internal
.write_runner_yaml <- function(runners_dir, name, config) {
  path <- file.path(runners_dir, paste0(name, ".yml"))
  if (.imaging_runner_path_is_symlink(path))
    stop("Runner configuration must not be a symbolic link.", call. = FALSE)
  dsHPC::register_dshpc_runner(config, name = name)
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
