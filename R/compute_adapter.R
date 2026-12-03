# The only dsHPC compatibility boundary. Keep 0.4 API names here until the SDK
# migration; resource-only paths never call this adapter or load dsHPC.
.imaging_hpc <- function(operation, ...) {
  if (!requireNamespace("dsHPC", quietly = TRUE)) {
    stop("compute_unavailable: dsHPC >= 0.4.0 is required for execution.",
         call. = FALSE)
  }
  if (utils::packageVersion("dsHPC") < "0.4.0") {
    stop("compute_incompatible: dsHPC >= 0.4.0 is required.", call. = FALSE)
  }
  if (identical(operation, "runtime_revision")) {
    revision <- getFromNamespace(".dshpc_runtime_revision", "dsHPC")(...)
    if (is.null(revision)) stop("Immutable dsHPC runtime revision is not configured.",
                                call. = FALSE)
    return(revision)
  }
  allowed <- c("hpcUnitSelectionInternal", "hpcRuntimeIdentityInternal",
    "hpcTrackingCreateInternal", "hpcTrackingPublishReferenceInternal",
    "hpcTrackingFinishInternal", "hpcTrackingForJobInternal",
    "hpcTrackingResolveOutputInternal", "hpcTrackingStatusInternal",
    "hpcStatusInternal", "hpcSubmitInternal", "count_active_jobs",
    "query_jobs_by_tag", "cancel_jobs_by_tag", "get_job_output_ref",
    "query_failed_jobs", "get_owner_id", "register_dshpc_publisher")
  if (identical(operation, ".dshpc_home")) {
    return(getFromNamespace(".dshpc_home", "dsHPC")(...))
  }
  if (!operation %in% allowed) stop("Unsupported compute adapter operation.",
                                   call. = FALSE)
  if (operation %in% c("hpcSubmitInternal", "hpcTrackingCreateInternal",
                       "hpcUnitSelectionInternal")) .ensure_imaging_compute()
  if (identical(operation, "hpcSubmitInternal")) {
    spec <- list(...)[[1L]]
    if (!is.list(spec)) spec <- .dsr_decode(spec)
    runners <- unique(vapply(Filter(function(step) !is.null(step$runner),
      spec$steps), `[[`, character(1), "runner"))
    for (runner in runners) .imaging_require_capability(
      .imaging_capabilities_for_runner(runner), runner = runner)
  }
  getExportedValue("dsHPC", operation)(...)
}

.imaging_compute_home <- function() {
  # Read the current 0.4 configuration convention without loading compute.
  environment_home <- Sys.getenv("DSHPC_HOME", "")
  home <- getOption("dshpc.home", getOption("default.dshpc.home",
    if (nzchar(environment_home)) environment_home else "/srv/dshpc"))
  if (!is.character(home) || length(home) != 1L || is.na(home) || !nzchar(home))
    stop("Compute storage is not configured.", call. = FALSE)
  home
}

.ensure_imaging_compute <- function() {
  home <- .imaging_compute_home()
  if (identical(.dsimaging_env$compute_home, home)) return(invisible(TRUE))
  .register_imaging_analysis_runners()
  .register_imaging_publishers()
  .dsimaging_env$compute_home <- home
  invisible(TRUE)
}

.register_imaging_publishers <- function() {
  for (entry in list(
    list(kind = "imaging_asset", fn = .imaging_asset_publisher),
    list(kind = "imaging_radiomics_asset", fn = .radiomics_publisher),
    list(kind = "imaging_radiomics_image_result", fn = .radiomics_image_publisher)
  )) .imaging_hpc("register_dshpc_publisher", entry$kind, entry$fn)
  invisible(TRUE)
}

.imaging_optional_package <- function(package, capability) {
  if (!requireNamespace(package, quietly = TRUE)) {
    stop(capability, "_unavailable: administrator must install ", package, ".",
         call. = FALSE)
  }
  invisible(TRUE)
}

.imaging_read_parquet <- function(...) {
  .imaging_optional_package("arrow", "parquet")
  arrow::read_parquet(...)
}

.imaging_write_parquet <- function(...) {
  .imaging_optional_package("arrow", "parquet")
  arrow::write_parquet(...)
}
