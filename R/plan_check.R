#' Check an imaging plan before submission
#' @param request_encoded B64 JSON domain request containing an authorized
#'   handle, operation, profile and segmenter.
#' @return Public capability states and scientific/runtime fingerprints only.
#' @export
imagingPlanCheckDS <- function(request_encoded) {
  .dsimaging_require_literal_arguments()
  req <- .imaging_allowed_list(.imaging_request(request_encoded),
    c("handle", "operation", "profile", "segmenter", "image_asset"), "plan request")
  authorized <- .authorized_imaging_dataset(req$handle, owner_env = parent.frame())
  if (!identical(req$operation, "radiomics"))
    return(.imaging_check_other_plan(req, authorized))
  segmenter <- .imaging_segmenter_spec(req$segmenter %||%
    list(provider = "existing_mask_asset", mask_asset = "masks"))
  profile <- .imaging_profile_spec(req$profile %||% list(name = "aerts_signature_v2"))
  effective <- tryCatch(.effective_radiomics_profile(profile, snapshot = FALSE),
                        error = function(e) NULL)
  if (!is.null(effective) && isTRUE(effective$document$voxel_based))
    effective <- tryCatch(.effective_radiomics_profile(profile, snapshot = TRUE),
                          error = function(e) NULL)
  ids <- unique(c("radiomics-cpu", .imaging_capabilities_for_segmenter(segmenter)))
  rows <- lapply(ids, .imaging_capability_status)
  truth <- function(field) all(vapply(rows, function(row) isTRUE(row[[field]]), logical(1)))
  result <- list(capability = "radiomics-cpu", configured = truth("configured"),
    installed = truth("installed"), validated = truth("validated"),
    enabled = truth("enabled"), model_ready = truth("model_ready"),
    ready = truth("ready") && !is.null(effective),
    reason_code = "ready", profile = profile$name,
    effective_settings_fingerprint = if (is.null(effective)) NULL else
      effective$effective_settings_hash,
    runtime_fingerprint = if (truth("validated")) compute_derivation_hash(
      contract = "plan-runtime-v1", capabilities = stats::setNames(
        lapply(rows, `[[`, "runtime_fingerprint"), ids)) else NULL)
  bad <- which(!vapply(rows, function(row) isTRUE(row$ready), logical(1)))
  if (length(bad)) result$reason_code <- rows[[bad[[1L]]]]$reason_code
  if (is.null(effective)) result$reason_code <- "profile_invalid"
  # Discovery checks installation metadata without loading compute or Python.
  if (!nzchar(system.file(package = "dsHPC"))) {
    result$ready <- FALSE; result$reason_code <- "compute_unavailable"
  } else if (utils::packageVersion("dsHPC") < "0.5.0") {
    result$ready <- FALSE; result$reason_code <- "compute_incompatible"
  }
  if (!nzchar(system.file(package = "processx"))) {
    result$ready <- FALSE; result$reason_code <- "validation_runtime_unavailable"
  }
  if (!nzchar(system.file(package = "arrow"))) {
    result$ready <- FALSE; result$reason_code <- "parquet_unavailable"
  }
  if (identical(segmenter$provider, "existing_mask_asset")) {
    available <- tryCatch({
      manifest <- .imaging_worker_manifest(authorized,
        asset_names = c("images", segmenter$mask_asset %||% "masks"))
      .imaging_worker_collection_map(authorized, manifest)
      TRUE
    }, error = function(e) FALSE)
    if (!available) { result$ready <- FALSE; result$reason_code <- "input_unavailable" }
  } else {
    runner <- .imaging_segmenter_runner(segmenter$provider)
    available <- tryCatch({
      .imaging_require_segmenter(segmenter)
      TRUE
    }, error = function(e) FALSE)
    if (!available) { result$ready <- FALSE; result$reason_code <- "segmenter_unavailable" }
  }
  result
}

# Compare scientific model content across sites. The complete local manifest
# also records mirror URLs and installation dates; those belong to runtime
# provenance and must not make identical models disagree scientifically.
.imaging_plan_model_identity <- function(capability) {
  model <- .imaging_capability_receipt(capability)$model
  if (is.null(model)) return(NULL)
  manifest <- tryCatch(suppressWarnings(jsonlite::fromJSON(model$manifest_path,
    simplifyVector = FALSE)), error = function(e) NULL)
  # Capability readiness independently checks the prepared manifest and files.
  if (is.null(manifest)) return(NULL)
  files <- lapply(manifest$files, function(x) x[c("path", "size", "sha256")])
  files <- files[order(vapply(files, `[[`, character(1), "path"))]
  compute_derivation_hash(contract = "imaging-plan-model-v1",
    provider = manifest$provider, task = manifest$task,
    upstream_version = manifest$upstream_version, runtime = manifest$runtime,
    files = files)
}

# Scientific identities contain normalized settings and model pins, never
# local installation paths. Bundle-relative model names bind runtime roles.
.imaging_other_plan <- function(req, operation = req$operation) {
  image_asset <- .imaging_safe_name(req$image_asset %||% "images", "image_asset")
  if (identical(operation, "foundation_model")) {
    profile <- .foundation_profile(req$profile %||% "pai_ct_research_sitk_v1")
    ids <- "foundation-model"
    settings <- profile
    name <- profile$profile
  } else if (identical(operation, "segmentation")) {
    settings <- .imaging_segmenter_spec(req$segmenter)
    ids <- .imaging_capabilities_for_segmenter(settings)
    name <- settings$provider
  } else stop("Unsupported imaging plan operation.", call. = FALSE)
  models <- stats::setNames(lapply(ids, .imaging_plan_model_identity), ids)
  list(operation = operation, profile = name, capabilities = ids,
    effective_settings_fingerprint = compute_derivation_hash(
      contract = "imaging-plan-v1", operation = operation,
      settings = settings, image_asset = image_asset, models = models))
}

.imaging_check_other_plan <- function(req, authorized) {
  plan <- .imaging_other_plan(req)
  ids <- plan$capabilities
  rows <- lapply(ids, .imaging_capability_status)
  truth <- function(field) all(vapply(rows, function(row) isTRUE(row[[field]]), logical(1)))
  result <- list(capability = if (length(ids)) ids[[1L]] else "source-masks",
    configured = truth("configured"), installed = truth("installed"),
    validated = truth("validated"), enabled = truth("enabled"),
    model_ready = truth("model_ready"), ready = truth("ready"),
    reason_code = "ready", profile = plan$profile,
    effective_settings_fingerprint = plan$effective_settings_fingerprint,
    runtime_fingerprint = if (truth("validated")) compute_derivation_hash(
      contract = "plan-runtime-v1", capabilities = stats::setNames(
        lapply(rows, `[[`, "runtime_fingerprint"), ids)) else NULL)
  bad <- which(!vapply(rows, function(row) isTRUE(row$ready), logical(1)))
  if (length(bad)) result$reason_code <- rows[[bad[[1L]]]]$reason_code
  if (!nzchar(system.file(package = "dsHPC")) || utils::packageVersion("dsHPC") < "0.5.0") {
    result$ready <- FALSE; result$reason_code <- "compute_unavailable"
  }
  if (!nzchar(system.file(package = "processx"))) {
    result$ready <- FALSE; result$reason_code <- "validation_runtime_unavailable"
  }
  # Keep the missing-capability reason, and do not load a model or preprocess.
  if (isTRUE(result$ready)) {
    available <- tryCatch({
      if (identical(req$operation, "foundation_model")) {
        profile <- .foundation_profile(plan$profile)
        receipt <- .imaging_capability_receipt("foundation-model")
        if (!identical(identical(profile$profile, "pai_ct_synthetic_v1"),
                       identical(receipt$variant, "synthetic"))) stop("Profile mismatch")
        .foundation_inputs(authorized, req$image_asset %||% "images")
      } else {
        segmenter <- .imaging_segmenter_spec(req$segmenter)
        .imaging_require_segmenter(segmenter)
        assets <- if (segmenter$provider == "existing_mask_asset")
          segmenter$mask_asset else req$image_asset %||% "images"
        manifest <- .imaging_worker_manifest(authorized, asset_names = assets)
        .imaging_worker_collection_map(authorized, manifest)
      }
      TRUE
    }, error = function(e) FALSE)
    if (!available) { result$ready <- FALSE; result$reason_code <- "input_unavailable" }
  }
  result
}

.imaging_enforce_plan <- function(req, operation) {
  expected <- req$expected_effective_settings_fingerprint
  if (is.null(expected)) return(NULL) # Standalone functions retain their contract.
  plan <- .imaging_other_plan(req, operation)
  if (!identical(expected, plan$effective_settings_fingerprint))
    stop("Effective scientific settings changed after plan check.", call. = FALSE)
  plan
}
