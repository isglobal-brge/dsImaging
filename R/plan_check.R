#' Check a radiomics plan before submission
#' @param request_encoded B64 JSON domain request containing an authorized
#'   handle, operation, profile and segmenter.
#' @return Public capability states and scientific/runtime fingerprints only.
#' @export
imagingPlanCheckDS <- function(request_encoded) {
  .dsimaging_require_literal_arguments()
  req <- .imaging_allowed_list(.imaging_request(request_encoded),
    c("handle", "operation", "profile", "segmenter"), "plan request")
  if (!identical(req$operation, "radiomics"))
    stop("Unsupported imaging plan operation.", call. = FALSE)
  authorized <- .authorized_imaging_dataset(req$handle, owner_env = parent.frame())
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
