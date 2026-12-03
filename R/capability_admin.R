# Administrator-managed optional capabilities. This API is deliberately absent
# from AggregateMethods/AssignMethods: analysts may discover but never prepare.

.imaging_capability_ids <- c("radiomics-cpu", "segmentation-cpu",
  "segmentation-gpu", "segmentation-lungmask", "segmentation-totalseg-v1", "foundation-model")

.imaging_capability_id <- function(capability) {
  if (!is.character(capability) || length(capability) != 1L ||
      is.na(capability) || !capability %in% .imaging_capability_ids)
    stop("Unknown imaging capability.", call. = FALSE)
  capability
}

.imaging_capability_manifest <- function(capability, variant = NULL) {
  capability <- .imaging_capability_id(capability)
  path <- system.file("capabilities", paste0(capability, ".json"), package = "dsImaging")
  if (!nzchar(path)) stop("Capability manifest is unavailable.", call. = FALSE)
  manifest <- jsonlite::fromJSON(path, simplifyVector = FALSE)
  selected <- variant %||% manifest$default_variant
  index <- which(vapply(manifest$variants, function(x) identical(x$id, selected), logical(1)))
  if (!isTRUE(manifest$reserved) && length(index) != 1L)
    stop("Unknown capability variant.", call. = FALSE)
  definition <- if (length(index)) manifest$variants[[index]] else NULL
  files <- path
  if (!is.null(definition)) files <- c(path,
    file.path(dirname(path), c(definition$lock, definition$inventory)),
    vapply(unlist(definition$scripts), function(x)
      system.file("python", x, package = "dsImaging"), character(1)),
    system.file("python", "dsimaging_capability_probe.py", package = "dsImaging"))
  if (!is.null(manifest$model_recipes)) files <- c(files, file.path(dirname(path), manifest$model_recipes))
  if (any(!nzchar(files)) || any(!file.exists(files)))
    stop("Capability manifest closure is incomplete.", call. = FALSE)
  hashes <- unname(vapply(files, digest::digest, character(1), file = TRUE, algo = "sha256"))
  list(manifest = manifest, variant = definition, directory = dirname(path),
    sha256 = digest::digest(jsonlite::toJSON(hashes, auto_unbox = FALSE),
      algo = "sha256", serialize = FALSE))
}

.imaging_capability_receipt_path <- function(capability) {
  file.path(.imaging_analysis_home(), "capabilities",
    paste0(.imaging_capability_id(capability), ".json"))
}

.imaging_capability_receipt <- function(capability) {
  path <- .imaging_capability_receipt_path(capability)
  if (!file.exists(path) || .imaging_runner_path_is_symlink(path)) return(NULL)
  tryCatch(jsonlite::fromJSON(path, simplifyVector = FALSE), error = function(e) NULL)
}

.imaging_capability_write <- function(capability, receipt) {
  path <- .imaging_capability_receipt_path(capability)
  directory <- dirname(path)
  if (.imaging_runner_path_is_symlink(directory) || .imaging_runner_path_is_symlink(path))
    stop("Capability state must not be a symbolic link.", call. = FALSE)
  if (!dir.exists(directory)) dir.create(directory, recursive = TRUE, mode = "0700")
  if (!dir.exists(directory) || file.access(directory, 2L) != 0L)
    stop("Capability state is not writable by this administrator.", call. = FALSE)
  mode <- bitwAnd(as.integer(file.info(directory)$mode), strtoi("0002", 8L))
  if (mode != 0L) stop("Capability state must not be world-writable.", call. = FALSE)
  tmp <- tempfile(".receipt-", tmpdir = directory)
  on.exit(unlink(tmp), add = TRUE)
  writeLines(jsonlite::toJSON(receipt, auto_unbox = TRUE, null = "null", pretty = TRUE), tmp)
  Sys.chmod(tmp, "0600")
  if (!file.rename(tmp, path)) stop("Could not save capability receipt.", call. = FALSE)
  invisible(path)
}

.imaging_capability_files_current <- function(receipt) {
  if (!is.list(receipt) || !isTRUE(receipt$validated)) return(FALSE)
  if (!is.null(receipt$container)) return(TRUE) # immutable local image attested by doctor
  if (!is.character(receipt$python) || !file.exists(receipt$python)) return(FALSE)
  if (!identical(digest::digest(receipt$python, file = TRUE, algo = "sha256"),
      receipt$identity$python_sha256)) return(FALSE)
  files <- receipt$files %||% list()
  if (!length(files)) return(FALSE)
  paths <- vapply(files, `[[`, character(1), "path")
  info <- suppressWarnings(file.info(paths))
  sizes <- vapply(files, function(x) as.numeric(x$size), numeric(1))
  mtimes <- vapply(files, function(x) as.numeric(x$mtime), numeric(1))
  if (anyNA(info$size) || any(info$isdir) || any(info$size != sizes) ||
      any(abs(as.numeric(info$mtime) - mtimes) > 0.001)) return(FALSE)
  markers <- receipt$markers %||% list()
  all(vapply(markers, function(x) file.exists(x$path) &&
    identical(digest::digest(x$path, file = TRUE, algo = "sha256"), x$sha256), logical(1)))
}

.imaging_capability_model_current <- function(receipt) {
  if (!isTRUE(receipt$requires_model)) return(TRUE)
  model <- receipt$model
  if (!is.list(model) || !isTRUE(model$ready) || !file.exists(model$manifest_path)) return(FALSE)
  if (!identical(digest::digest(model$manifest_path, file = TRUE, algo = "sha256"),
      model$manifest_sha256)) return(FALSE)
  if (!file.exists(model$registry_path) ||
      !identical(digest::digest(model$registry_path, file = TRUE, algo = "sha256"),
        model$registry_sha256)) return(FALSE)
  files <- model$files %||% list()
  if (!length(files)) return(FALSE)
  info <- suppressWarnings(file.info(vapply(files, `[[`, character(1), "path")))
  !anyNA(info$size) && all(info$size == vapply(files, function(x) as.numeric(x$size), numeric(1))) &&
    all(abs(as.numeric(info$mtime) - vapply(files, function(x) as.numeric(x$mtime), numeric(1))) < 0.001)
}

.imaging_capability_status <- function(capability) {
  capability <- .imaging_capability_id(capability)
  receipt <- .imaging_capability_receipt(capability)
  config <- tryCatch(.imaging_capability_manifest(capability, receipt$variant), error = function(e) NULL)
  current <- !is.null(config) && !is.null(receipt) &&
    identical(receipt$manifest_sha256, config$sha256)
  installed <- current && isTRUE(receipt$installed) &&
    (if (is.null(receipt$container)) file.exists(receipt$python %||% "") else
      nzchar(Sys.which(receipt$container_runtime %||% "docker")))
  validated <- installed && .imaging_capability_files_current(receipt)
  # dsHPC 0.4 has no validated mount contract for admitted sources, effective
  # settings, staging and model roots in standalone runner containers. A smoke
  # validated image is useful administrator evidence, not execution readiness.
  container_blocked <- !is.null(receipt$container)
  enabled <- !container_blocked && !is.null(receipt) && isTRUE(receipt$enabled)
  model_ready <- validated && .imaging_capability_model_current(receipt)
  ready <- validated && enabled && model_ready
  reason <- if (is.null(config)) "manifest_unavailable" else if (isTRUE(config$manifest$reserved))
    "reserved" else if (is.null(receipt)) "not_prepared" else if (!current)
    "manifest_changed" else if (!installed) "not_installed" else if (!validated)
    "validation_required" else if (container_blocked) "container_execution_unvalidated" else
    if (!enabled) "disabled" else if (!model_ready)
    "model_required" else "ready"
  list(id = capability, configured = !is.null(receipt), installed = installed,
    validated = validated, enabled = enabled, model_ready = model_ready, ready = ready,
    reason_code = reason,
    runtime_fingerprint = if (validated) receipt$runtime_fingerprint else NA_character_,
    manifest_sha256 = if (!is.null(config)) config$sha256 else NA_character_)
}

.imaging_capability_python <- function(capability) {
  capability <- .imaging_capability_id(capability)
  receipt <- .imaging_capability_receipt(capability)
  if (!is.null(receipt$python)) return(as.character(receipt$python))
  framework <- switch(capability, `radiomics-cpu` = "radiomics",
    `segmentation-cpu` = "segmentation-cpu", `segmentation-gpu` = "segmentation-gpu",
    `segmentation-lungmask` = "segmentation-lungmask",
    `segmentation-totalseg-v1` = "segmentation-totalseg-v1",
    "foundation-model")
  file.path(.imaging_analysis_option("venv_root", "/var/lib/dsimaging/venvs"), framework, "bin", "python")
}

.imaging_capability_identity <- function(capability) {
  row <- .imaging_require_capability(capability)
  row$runtime_fingerprint
}

.imaging_require_capability <- function(capability, runner = NULL) {
  row <- .imaging_capability_status(capability)
  if (!isTRUE(row$ready)) stop("Imaging capability ", capability,
    " is unavailable (", row$reason_code, ").", call. = FALSE)
  if (!is.null(runner) && !runner %in% unlist(.imaging_capability_receipt(capability)$runners))
    stop("Imaging runner is unavailable in the prepared capability.", call. = FALSE)
  invisible(row)
}

.imaging_capabilities_for_runner <- function(runner) {
  if (runner == "ct_lung_threshold") return("segmentation-cpu")
  if (runner == "totalsegmentator_v1_infer") return("segmentation-totalseg-v1")
  if (runner == "lungmask_infer") {
    dedicated <- .imaging_capability_receipt("segmentation-lungmask")
    if (isTRUE(dedicated$enabled)) return("segmentation-lungmask")
    # Existing custom installations keep their selected CPU/GPU route.
    legacy <- .imaging_capability_receipt("segmentation-gpu")
    if (isTRUE(legacy$enabled) && runner %in% unlist(legacy$runners)) return("segmentation-gpu")
    legacy <- .imaging_capability_receipt("segmentation-cpu")
    if (isTRUE(legacy$enabled) && runner %in% unlist(legacy$runners)) return("segmentation-cpu")
    return("segmentation-lungmask")
  }
  if (runner %in% c("lungmask_infer", "totalsegmentator_infer", "nnunetv2_predict", "monai_bundle_infer")) {
    gpu <- .imaging_capability_receipt("segmentation-gpu")
    if (isTRUE(gpu$enabled) && runner %in% unlist(gpu$runners)) return("segmentation-gpu")
    return("segmentation-cpu")
  }
  if (runner == "foundation_model") return("foundation-model")
  "radiomics-cpu"
}

.imaging_capabilities_for_segmenter <- function(segmenter) {
  provider <- segmenter$provider %||% "existing_mask_asset"
  if (provider == "existing_mask_asset") return(character())
  runner <- switch(provider, lungmask = "lungmask_infer", monai = "monai_bundle_infer",
    totalsegmentator_v1 = "totalsegmentator_v1_infer",
    nnunetv2 = "nnunetv2_predict", totalsegmentator = "totalsegmentator_infer", provider)
  .imaging_capabilities_for_runner(runner)
}

.imaging_require_segmenter <- function(segmenter) {
  ids <- .imaging_capabilities_for_segmenter(segmenter)
  if (!length(ids)) return(invisible(TRUE))
  provider <- segmenter$provider
  runner <- switch(provider, lungmask = "lungmask_infer", monai = "monai_bundle_infer",
    totalsegmentator_v1 = "totalsegmentator_v1_infer",
    nnunetv2 = "nnunetv2_predict", totalsegmentator = "totalsegmentator_infer", provider)
  .imaging_require_capability(ids, runner)
  if (identical(runner, "ct_lung_threshold")) return(invisible(TRUE))
  provider <- switch(runner, lungmask_infer = "lungmask", monai_bundle_infer = "monai",
    totalsegmentator_v1_infer = "totalsegmentator_v1",
    nnunetv2_predict = "nnunetv2", totalsegmentator_infer = "totalsegmentator")
  task <- segmenter$bundle_name %||% segmenter$model_name %||% segmenter$task %||% "total"
  model <- .imaging_capability_receipt(ids)$model
  if (!identical(model$provider, provider) || !identical(model$task, task))
    stop("Requested model is not prepared for this capability.", call. = FALSE)
  invisible(TRUE)
}

.imaging_run_admin <- function(command, args, timeout = 300L) {
  out <- tempfile("dsimaging-store-")
  err <- tempfile("dsimaging-store-")
  on.exit(unlink(c(out, err)), add = TRUE)
  status <- suppressWarnings(system2(command, vapply(args, shQuote, character(1)),
    stdout = out, stderr = err, timeout = timeout,
    env = c("PYTHONDONTWRITEBYTECODE=1", "OPENBLAS_NUM_THREADS=1", "OMP_NUM_THREADS=1",
      "PIP_DISABLE_PIP_VERSION_CHECK=1", "PIP_NO_CACHE_DIR=1")))
  list(status = as.integer(status), stdout = paste(readLines(out, warn = FALSE), collapse = "\n"),
    stderr = paste(readLines(err, warn = FALSE), collapse = "\n"))
}

.imaging_validate_capability <- function(config, python = NULL, container = NULL,
                                         container_runtime = "docker") {
  inventory <- jsonlite::fromJSON(file.path(config$directory, config$variant$inventory),
    simplifyVector = FALSE)
  directory <- tempfile("dsimaging-doctor-")
  dir.create(directory)
  on.exit(unlink(directory, recursive = TRUE), add = TRUE)
  request <- file.path(directory, "request.json")
  output <- file.path(directory, "result.json")
  writeLines(jsonlite::toJSON(list(packages = inventory$packages,
    smoke = config$variant$smoke, torch_variant = config$variant$torch_variant),
    auto_unbox = TRUE, null = "null"), request)
  script <- system.file("python", "dsimaging_capability_probe.py", package = "dsImaging")
  if (is.null(container)) {
    result <- .imaging_run_admin(python, c(script, "--request", request, "--output", output))
  } else {
    if (!container_runtime %in% c("docker", "podman"))
      stop("Container validation supports docker or podman.", call. = FALSE)
    inspect <- .imaging_run_admin(container_runtime, c("image", "inspect", container))
    if (inspect$status != 0L) stop("Pinned container is not installed locally; prepare never pulls images.", call. = FALSE)
    result <- .imaging_run_admin(container_runtime, c("run", "--rm", "--pull=never", "--network=none",
      if (startsWith(config$variant$torch_variant %||% "", "cuda")) c("--gpus", "all"),
      "-v", paste0(dirname(script), ":/dsimaging-scripts:ro"),
      "-v", paste0(directory, ":/dsimaging-doctor:rw"), container,
      "python", "/dsimaging-scripts/dsimaging_capability_probe.py",
      "--request", "/dsimaging-doctor/request.json", "--output", "/dsimaging-doctor/result.json"))
  }
  if (!file.exists(output)) return(list(installed = FALSE, validated = FALSE,
    diagnostics = result$stderr, reason_code = "validation_failed"))
  probe <- jsonlite::fromJSON(output, simplifyVector = FALSE)
  if (!is.null(container)) {
    probe$files <- probe$markers <- list()
    probe$python <- NULL
  }
  probe
}

.imaging_prepare_model <- function(model, provision_model = FALSE) {
  if (is.null(model)) return(NULL)
  if (!is.list(model) || !identical(sort(names(model)), c("provider", "task")))
    stop("model must contain provider and task from an administrator recipe.", call. = FALSE)
  provider <- .model_bundle_identifier(model$provider, "provider")
  task <- .model_bundle_identifier(model$task, "task")
  if (isTRUE(provision_model)) install_model(provider, task)
  verified <- .model_bundle_command("verify", c("--provider", provider, "--task", task))
  manifest_path <- file.path(.models_dir(), provider, task, "manifest.json")
  registry_path <- file.path(.model_registry_path(), provider, paste0(task, ".json"))
  manifest <- jsonlite::fromJSON(manifest_path, simplifyVector = FALSE)
  files <- lapply(manifest$files, function(x) {
    path <- file.path(dirname(manifest_path), x$path)
    info <- file.info(path)
    list(path = path, size = info$size, mtime = as.numeric(info$mtime))
  })
  list(provider = provider, task = task, ready = isTRUE(verified$ready),
    upstream_version = manifest$upstream_version,
    manifest_sha256 = verified$manifest_sha256, manifest_path = manifest_path,
    registry_path = registry_path, registry_sha256 = digest::digest(registry_path,
      file = TRUE, algo = "sha256"), files = files)
}

#' Prepare an optional imaging capability as an administrator
#'
#' Adopt an existing locked runtime, or explicitly create a user-space virtual
#' environment from a prefetched hash-locked wheel/source directory. No network
#' downloads occur unless provision_model is explicitly requested. This function
#' is never registered as a DataSHIELD method.
#'
#' @param capability Capability ID returned by doctor(), such as radiomics-cpu,
#'   segmentation-lungmask or segmentation-totalseg-v1.
#' @param python Existing interpreter; with install=TRUE, the CPython 3.11 base.
#' @param library New virtual environment directory for install=TRUE.
#' @param install Explicitly install packages from wheelhouse. Default FALSE.
#' @param wheelhouse Prefetched exact artifacts from the bundled lock inventory.
#' @param variant Manifest variant; default is the manifest default.
#' @param container Optional locally installed image with immutable sha256 digest.
#' @param container_runtime docker or podman; validation never pulls.
#' @param enable Enable a successfully validated host runtime. Default TRUE.
#'   Standalone runner containers remain disabled on the current dsHPC adapter.
#' @param model Optional list(provider, task) identifying a verified local model.
#' @param provision_model Explicitly install that model from its pinned recipe.
#' @return Administrator doctor report; detailed receipts remain site-local.
#' @export
prepare <- function(capability, python = NULL, library = NULL, install = FALSE,
                    wheelhouse = NULL, variant = NULL, container = NULL,
                    container_runtime = "docker", enable = TRUE, model = NULL,
                    provision_model = FALSE) {
  capability <- .imaging_capability_id(capability)
  config <- .imaging_capability_manifest(capability, variant)
  if (isTRUE(config$manifest$reserved)) stop("Capability is reserved and has no executable adapter.", call. = FALSE)
  for (flag in list(install, enable, provision_model))
    if (!is.logical(flag) || length(flag) != 1L || is.na(flag)) stop("Preparation flags must be TRUE or FALSE.", call. = FALSE)
  if (!is.null(container) && (!is.character(container) || length(container) != 1L ||
      is.na(container) || !grepl("@sha256:[0-9a-f]{64}$", container)))
    stop("Container preparation requires an immutable sha256 image reference.", call. = FALSE)
  if (!is.null(container) && (install || !is.null(python)))
    stop("Choose an existing container or a Python runtime.", call. = FALSE)
  if (is.null(container)) {
    python <- python %||% .imaging_capability_python(capability)
    if (!file.exists(python)) stop("Administrator-provisioned Python is unavailable.", call. = FALSE)
    # Preserve the virtualenv launcher symlink: resolving it selects base Python.
    python <- file.path(normalizePath(dirname(python), mustWork = TRUE), basename(python))
  }
  if (install) {
    if (is.null(wheelhouse) || !dir.exists(wheelhouse))
      stop("install=TRUE requires a prefetched wheelhouse; prepare does not download packages.", call. = FALSE)
    library <- library %||% file.path(.imaging_analysis_home(), "venvs", capability, config$sha256)
    if (file.exists(library) || dir.exists(library))
      stop("Refusing to overwrite an existing runtime; choose a new library directory.", call. = FALSE)
    created <- .imaging_run_admin(python, c("-m", "venv", library))
    if (created$status != 0L) stop("Virtual environment creation failed: ", created$stderr, call. = FALSE)
    python <- file.path(normalizePath(library, mustWork = TRUE), "bin", "python")
    for (lock in c(file.path(config$directory, "locks", "build.txt"),
                   file.path(config$directory, config$variant$lock))) {
      installed <- .imaging_run_admin(python, c("-m", "pip", "install", "--no-index",
        "--find-links", normalizePath(wheelhouse, mustWork = TRUE), "--require-hashes",
        "--no-build-isolation", "-r", lock), timeout = 900L)
      if (installed$status != 0L) stop("Locked installation failed; unenabled runtime retained for diagnosis: ",
        installed$stderr, call. = FALSE)
    }
  }
  probe <- .imaging_validate_capability(config, python, container, container_runtime)
  model_receipt <- if (isTRUE(probe$validated)) .imaging_prepare_model(model, provision_model) else NULL
  model_matches <- if (identical(capability, "foundation-model")) {
    identical(model_receipt$provider, "fmcib") &&
      identical(model_receipt$task, "pai-ct-v1") &&
      identical(model_receipt$upstream_version, "0.0.1a21") &&
      identical(probe$identity$packages$monai$version, "1.4.0")
  } else if (identical(capability, "segmentation-lungmask")) {
    identical(model_receipt$provider, "lungmask") &&
      identical(model_receipt$upstream_version, probe$identity$packages$lungmask$version)
  } else if (identical(capability, "segmentation-totalseg-v1")) {
    identical(model_receipt$provider, "totalsegmentator_v1") &&
      identical(model_receipt$task, "total") &&
      identical(model_receipt$upstream_version, probe$identity$packages$totalsegmentator$version)
  } else identical(model_receipt$provider, "monai") &&
    identical(model_receipt$upstream_version, probe$identity$packages$monai$version)
  if (!is.null(model_receipt) && (!isTRUE(config$variant$requires_model) || !model_matches))
    stop("Model provider/version does not match the capability lock.", call. = FALSE)
  receipt <- c(list(schema_version = 1L, capability = capability,
    variant = config$variant$id, manifest_sha256 = config$sha256,
    enabled = enable && isTRUE(probe$validated) && is.null(container), container = container,
    container_runtime = if (!is.null(container)) container_runtime else NULL,
    requires_model = isTRUE(config$variant$requires_model), model = model_receipt,
    runners = config$variant$runners,
    prepared_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC")), probe)
  receipt$runtime_fingerprint <- if (isTRUE(probe$validated)) digest::digest(
    jsonlite::toJSON(list(contract = "dsImaging-capability-1", manifest = config$sha256,
      runtime = probe$identity, container = container,
      model = model_receipt$manifest_sha256), auto_unbox = TRUE, null = "null"),
    algo = "sha256", serialize = FALSE) else NULL
  .imaging_capability_write(capability, receipt)
  if (isTRUE(probe$validated) && requireNamespace("dsHPC", quietly = TRUE))
    .register_imaging_analysis_runners(capabilities = capability)
  if (!isTRUE(probe$validated)) warning("Capability validation failed; inspect doctor(..., details=TRUE).", call. = FALSE)
  doctor(capability)
}

#' Inspect or revalidate administrator-managed imaging capabilities
#'
#' Default inspection is pure R and never starts Python or dsHPC. validate=TRUE
#' reruns the locked synthetic smoke test. Paths and diagnostics are available
#' only through this administrator function, never the public DS projection.
#'
#' @param capability Optional capability identifier; NULL inspects all.
#' @param validate Rerun validation of prepared runtimes, without installing.
#' @param details Return private receipts along with the public state table.
#' @return Data frame, or list(status, receipts) for details=TRUE.
#' @export
doctor <- function(capability = NULL, validate = FALSE, details = FALSE) {
  ids <- if (is.null(capability)) .imaging_capability_ids else .imaging_capability_id(capability)
  if (isTRUE(validate)) for (id in ids) {
    previous <- .imaging_capability_receipt(id)
    if (is.null(previous)) next
    prepare(id, python = if (is.null(previous$container)) previous$python else NULL,
      container = previous$container, container_runtime = previous$container_runtime %||% "docker",
      variant = previous$variant, enable = isTRUE(previous$enabled),
      model = if (is.list(previous$model)) previous$model[c("provider", "task")] else NULL)
  }
  rows <- do.call(rbind, lapply(ids, function(id)
    as.data.frame(.imaging_capability_status(id), stringsAsFactors = FALSE)))
  rownames(rows) <- NULL
  if (isTRUE(details)) return(list(status = rows,
    receipts = stats::setNames(lapply(ids, .imaging_capability_receipt), ids)))
  rows
}

# Registration validates provider-specific closure in the Python verifier.
# Read-side discovery verifies that exact administrator-pinned manifest and
# every listed file in R; it does not need a Python interpreter.
.imaging_list_models_r <- function() {
  empty <- data.frame(name = character(), provider = character(), task = character(),
    path = character(), installed_at = character(), manifest_sha256 = character(),
    ready = logical(), stringsAsFactors = FALSE)
  registry <- .model_registry_path()
  if (!dir.exists(registry) || .imaging_runner_path_is_symlink(registry)) return(empty)
  rows <- list()
  for (provider in c("lungmask", "monai", "nnunetv2", "totalsegmentator", "totalsegmentator_v1")) {
    directory <- file.path(registry, provider)
    if (!dir.exists(directory) || .imaging_runner_path_is_symlink(directory)) next
    for (record in list.files(directory, pattern = "[.]json$", full.names = TRUE)) {
      task <- sub("[.]json$", "", basename(record))
      if (is.na(.safe_public_identifier(task))) next
      root <- file.path(.models_dir(), provider, task)
      entry <- NULL
      sha <- NA_character_
      ready <- isTRUE(tryCatch({
        if (.imaging_runner_path_is_symlink(record) || .imaging_runner_path_is_symlink(root) ||
            .imaging_runner_path_is_symlink(dirname(root))) stop("symbolic link")
        entry <- jsonlite::fromJSON(record, simplifyVector = FALSE)
        if (!identical(entry$schema_version, 1L) || !identical(entry$provider, provider) ||
            !identical(entry$task, task) || !grepl("^[a-f0-9]{64}$", entry$manifest_sha256 %||% ""))
          stop("invalid registry")
        manifest_path <- file.path(root, "manifest.json")
        sha <- digest::digest(manifest_path, file = TRUE, algo = "sha256")
        if (!identical(sha, entry$manifest_sha256)) stop("manifest changed")
        manifest <- jsonlite::fromJSON(manifest_path, simplifyVector = FALSE)
        if (!identical(manifest$schema_version, 1L) || !identical(manifest$provider, provider) ||
            !identical(manifest$task, task) || !length(manifest$files)) stop("invalid manifest")
        names <- vapply(manifest$files, `[[`, character(1), "path")
        if (anyDuplicated(names) || any(!nzchar(names)) || any(grepl("^/|\\\\", names)) ||
            any(vapply(strsplit(names, "/", fixed = TRUE), function(parts)
              any(parts %in% c("", ".", "..")), logical(1)))) stop("invalid model path")
        all_files <- list.files(root, all.files = TRUE, recursive = TRUE,
          full.names = TRUE, include.dirs = TRUE, no.. = TRUE)
        if (any(vapply(all_files, .imaging_runner_path_is_symlink, logical(1)))) stop("symbolic link")
        actual <- all_files[!file.info(all_files)$isdir]
        prefix <- paste0(normalizePath(root, winslash = "/", mustWork = TRUE), "/")
        relative <- substring(normalizePath(actual, winslash = "/", mustWork = TRUE), nchar(prefix) + 1L)
        if (!setequal(relative, c("manifest.json", names))) stop("file closure changed")
        for (file in manifest$files) {
          path <- file.path(root, file$path)
          if (!is.numeric(file$size) || !identical(as.numeric(file.info(path)$size), as.numeric(file$size)) ||
              !identical(digest::digest(path, file = TRUE, algo = "sha256"), file$sha256))
            stop("model file changed")
        }
        TRUE
      }, error = function(e) FALSE))
      rows[[length(rows) + 1L]] <- data.frame(name = entry$name %||% task,
        provider = provider, task = task, path = root,
        installed_at = entry$registered_at %||% NA_character_,
        manifest_sha256 = if (ready) sha else NA_character_, ready = ready,
        stringsAsFactors = FALSE)
    }
  }
  if (!length(rows)) return(empty)
  do.call(rbind, rows)
}
