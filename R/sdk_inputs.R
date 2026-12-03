# Convert an authorized domain plan to the installed dsHPC SDK. Private context
# files are consumed here, never by a compute worker; only immutable copies of
# the exact admitted files and the required scientific settings are staged.
.imaging_sdk_cohort <- function(config, runner = NULL) {
  root <- file.path(.imaging_analysis_home(), "sdk-inputs")
  dir.create(root, recursive = TRUE, showWarnings = FALSE, mode = "0700")
  stage <- tempfile("cohort-", tmpdir = root)
  dir.create(stage, mode = "0700")
  archive <- paste0(stage, ".tar")
  ok <- FALSE
  on.exit({ unlink(stage, recursive = TRUE); if (!ok) unlink(archive) }, add = TRUE)
  copy_input <- function(path, relative, hash = NULL, size = NULL) {
    descriptor <- dsHPC::ds_input_file(path, "file", sha256 = hash)
    if (!is.null(size) && !identical(as.numeric(file.info(path)$size), as.numeric(size)))
      stop("Admitted input size changed before staging.", call. = FALSE)
    target <- file.path(stage, relative)
    dir.create(dirname(target), recursive = TRUE, showWarnings = FALSE, mode = "0700")
    if (!file.copy(descriptor$path, target, overwrite = FALSE))
      stop("Imaging SDK input staging failed.", call. = FALSE)
    Sys.chmod(target, "0600")
    if (!identical(digest::digest(file = target, algo = "sha256"), descriptor$sha256))
      stop("Imaging SDK input integrity changed.", call. = FALSE)
    relative
  }
  suffix <- function(path) {
    endings <- c(".nii.gz", ".nii", ".nrrd", ".mha", ".dcm", ".png", ".jpg", ".jpeg", ".tif", ".tiff", ".svs", ".yaml", ".json")
    found <- endings[endsWith(tolower(path), endings)]
    if (length(found)) found[[1L]] else ".bin"
  }
  payload <- list(schema_version = 1L, config = config, context = NULL)
  payload$config$worker_context <- NULL
  if (!is.null(config$worker_context)) {
    expected <- .imaging_worker_context_file(config$dataset_id)
    if (!identical(normalizePath(config$worker_context, mustWork = TRUE),
                   normalizePath(expected, mustWork = TRUE)))
      stop("Imaging context is unavailable.", call. = FALSE)
    context <- yaml::read_yaml(expected)
    if (!identical(context$context_id, config$dataset_id))
      stop("Imaging context is unavailable.", call. = FALSE)
    resolved <- resolve_dataset(config$dataset_id)
    mapping <- context$collection_map
    assets <- as.character(unlist(mapping$asset_names, use.names = FALSE))
    if (!length(assets)) stop("Imaging context has no admitted inputs.", call. = FALSE)
    records_by_asset <- mapping$records_by_asset %||% stats::setNames(list(mapping$records), assets)
    for (asset in assets) {
      records <- records_by_asset[[asset]]
      if (!is.list(records) || !length(records)) stop("Imaging input roster is unavailable.", call. = FALSE)
      for (i in seq_along(records)) {
        record <- records[[i]]
        token <- paste0("case_", gsub("-", "", uuid::UUIDgenerate()))
        if (identical(record$source_kind, "dicom_series")) {
          files <- record$files
          for (j in seq_along(files)) {
            old <- files[[j]]
            uri <- paste0(sub("/+$", "", context$manifest$assets[[asset]]$uri), "/", old$path)
            local <- .stage_backend_file_for_job(uri, record$sample_id, config$dataset_id,
              resolved$backend, asset, old$content_hash, old$size, old$version_id)
            rel <- paste0(token, "/slice_", sprintf("%06d", j), suffix(uri))
            copy_input(local, file.path(asset, rel), old$content_hash, old$size)
            files[[j]] <- list(path = rel, size = old$size, content_hash = old$content_hash)
          }
          lines <- vapply(files, function(x) paste0(x$path, "\t", x$size, "\t", x$content_hash, "\n"), character(1))
          record$relative_path <- token
          record$content_hash <- digest::digest(paste0(lines, collapse = ""), algo = "sha256", serialize = FALSE)
          record$files <- files
        } else {
          local <- .stage_backend_file_for_job(record$uri, record$sample_id, config$dataset_id,
            resolved$backend, asset, record$content_hash, record$size, record$version_id)
          record$relative_path <- paste0(token, suffix(record$uri))
          copy_input(local, file.path(asset, record$relative_path), record$content_hash, record$size)
        }
        record$uri <- paste0("@bundle/", asset, "/", record$relative_path)
        record$version_id <- NULL
        records[[i]] <- record
      }
      records_by_asset[[asset]] <- records
      context$manifest$assets[[asset]] <- list(uri = paste0("@bundle/", asset))
    }
    context$collection_map$records_by_asset <- records_by_asset
    # jsonlite's auto_unbox must not turn a one-asset or one-patient roster
    # into a scalar: the request contract requires arrays at every cardinality.
    context$collection_map$asset_names <- as.list(assets)
    context$collection_map$records <- NULL
    for (field in c("sample_ids", "privacy_ids", "privacy_units", "unit_multiplicity")) {
      roster <- context$manifest$.dsimaging_privacy_roster
      if (!is.null(roster[[field]]))
        context$manifest$.dsimaging_privacy_roster[[field]] <- as.list(unname(roster[[field]]))
    }
    context$backend <- list(type = "file", config = list())
    # The worker does not need source URL, registry, credential reference, or
    # source index paths. Only roster and exact staged mapping are retained.
    context$manifest <- context$manifest[c("dataset_id", "assets", ".dsimaging_privacy_roster", ".dsimaging_collection_seal")]
    payload$context <- context
  }
  for (field in c("image", "mask", "settings_file")) {
    path <- config[[field]]
    if (is.null(path)) next
    relative <- copy_input(path, paste0(field, suffix(path)),
      hash = if (field == "settings_file") config$settings_sha256 else NULL)
    payload$config[[field]] <- paste0("@bundle/", relative)
  }
  # Model bundles are exact administrator-pinned files, staged independently
  # of the source dataset. The worker never reads the site's model registry.
  if (!is.null(runner) && runner %in% c("lungmask_infer", "totalsegmentator_infer",
      "totalsegmentator_v1_infer",
      "nnunetv2_predict", "monai_bundle_infer")) {
    receipt <- .imaging_capability_receipt(.imaging_capabilities_for_runner(runner))
    model <- receipt$model
    if (!is.list(model) || !isTRUE(model$ready))
      stop("Prepared model bundle is unavailable.", call. = FALSE)
    manifest <- jsonlite::fromJSON(model$manifest_path, simplifyVector = FALSE)
    prefix <- file.path("models", model$provider, model$task)
    copy_input(model$manifest_path, file.path(prefix, "manifest.json"), model$manifest_sha256)
    copy_input(model$registry_path, file.path("models", "registry", model$provider,
      paste0(model$task, ".json")), model$registry_sha256)
    for (entry in manifest$files)
      copy_input(file.path(dirname(model$manifest_path), entry$path),
        file.path(prefix, entry$path), entry$sha256, entry$size)
    payload$config$model_root <- "@bundle/models"
    payload$config$model_registry <- "@bundle/models/registry"
  }
  payload$config$generation_id <- NULL
  jsonlite::write_json(payload, file.path(stage, "context.json"), auto_unbox = TRUE, null = "null", digits = NA)
  oldwd <- getwd()
  on.exit(setwd(oldwd), add = TRUE)
  setwd(stage)
  utils::tar(archive, files = list.files(".", all.files = FALSE), compression = "none", tar = "internal")
  Sys.chmod(archive, "0600")
  out <- dsHPC::ds_input_file(archive, "imaging_cohort")
  ok <- TRUE
  out
}

.imaging_sdk_job <- function(job) {
  steps <- job$steps
  keep <- rep(TRUE, length(steps))
  publications <- which(vapply(steps, function(x) identical(x$type, "publish_asset"), logical(1)))
  # The 0.5.0 SDK binds one publication reference per tracking root. Intermediate
  # segmentations remain private pipeline artifacts; only final assets publish.
  if (length(publications) > 1L) keep[utils::head(publications, -1L)] <- FALSE
  new_indices <- cumsum(keep)
  for (i in seq_along(steps)) {
    if (!keep[[i]]) next
    step <- steps[[i]]
    if (step$type %in% c("segment", "extract", "run_artifact")) {
      # Foundation/model packages already supply typed immutable artifacts.
      if (length(step$artifacts %||% list())) {
        class(step) <- c("dshpc_step", "list")
        steps[[i]] <- step
        next
      }
      runner <- step$runner
      .imaging_require_capability(.imaging_capabilities_for_runner(runner), runner)
      config <- step$config %||% list()
      contracts <- .imaging_sdk_param_contract(runner)
      params <- config[intersect(names(config), names(contracts))]
      scalar <- vapply(params, function(x) is.atomic(x) && length(x) == 1L && !is.na(x), logical(1))
      params <- params[scalar]
      if (runner == "pyradiomics_extract" && !is.null(config$name)) params$profile_name <- config$name
      inputs <- step$inputs
      if (!is.null(inputs)) inputs <- lapply(inputs, function(index) {
        if (is.numeric(index) && length(index) == 1L) new_indices[[index]] else index
      })
      steps[[i]] <- dsHPC::ds_step_run_artifact(runner, params = params,
        artifacts = list(cohort = .imaging_sdk_cohort(config, runner)), inputs = inputs)
    } else if (identical(step$type, "publish_asset") && is.null(step$outputs)) {
      steps[[i]] <- dsHPC::ds_step_publish(step$publish_kind,
        outputs = .imaging_sdk_output_contract(), config = list(domain_step = step,
          owner_id = job$.owner %||% .dsr_owner_id(), visibility = job$visibility %||% "private"),
        publisher_package = "dsImaging")
    } else if (identical(step$type, "resolve_dataset")) {
      steps[[i]] <- dsHPC::ds_step_emit("imaging_context", list(schema_version = 1L))
    } else if (identical(step$type, "emit")) {
      # Input paths and source identities belong in typed private inputs.
      steps[[i]] <- dsHPC::ds_step_emit(step$output_name, list(schema_version = 1L))
    } else if (identical(step$type, "safe_summary")) {
      steps[[i]] <- dsHPC::ds_step_safe_summary()
    } else {
      class(step) <- c("dshpc_step", "list")
      steps[[i]] <- step
    }
  }
  out <- dsHPC::ds_job(steps = steps[keep], name = job$name, label = job$label,
    tags = job$tags, visibility = job$visibility %||% "private",
    resource_class = job$resource_class, reuse_fingerprint = job$reuse_fingerprint)
  for (name in c(".owner", "content_hashes", "cache", "cacheable"))
    if (!is.null(job[[name]])) out[[name]] <- job[[name]]
  out
}

.imaging_sdk_submit <- function(job, session_env = NULL, unit_selection = NULL,
                                tracking_id = NULL, tracking_role = "child",
                                tracking_finalize = FALSE) {
  .ensure_imaging_compute()
  job <- .imaging_sdk_job(job)
  # Acceptance of worker output is entirely dsHPC's signed completion path.
  # Domain code never treats a mutable backend status file as completion.
  dsHPC::ds_submit(job, session_env = session_env, unit_selection = unit_selection,
    tracking_id = tracking_id, tracking_role = tracking_role,
    tracking_finalize = tracking_finalize)
}
