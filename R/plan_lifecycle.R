# Private recovery receipts for single-job study plans. These are execution
# state, created by submission; no administrator registers studies or operations.
.imaging_plan_record_path <- function(tracking_id) {
  path <- file.path(.imaging_analysis_home(), "plan-runs",
    paste0(.imaging_tracking_id(tracking_id), ".json"))
  if (.imaging_runner_path_is_symlink(path) ||
      .imaging_runner_path_is_symlink(dirname(path)))
    stop("Imaging plan recovery state is unavailable.", call. = FALSE)
  path
}

.imaging_seal_plan_workflow <- function(reference, plan, runtime, owner_env,
                                        collection_seal = NULL) {
  if (is.null(plan)) return(reference)
  state <- .imaging_session_state(owner_env, create = FALSE)
  workflows <- state$workflows
  entry <- workflows[[reference$capability]]
  workflow <- entry$workflow
  if (!is.list(workflow) || !grepl("^[0-9a-f]{64}$", runtime))
    stop("Imaging plan submission is unavailable.", call. = FALSE)
  plan$capabilities <- NULL
  plan$runtime_fingerprint <- runtime
  workflow$plan <- plan
  if (identical(workflow$action, "source_asset")) {
    workflow$collection_seal <- .asset_collection_seal(collection_seal, required = TRUE)
    workflow$derivation_hash <- compute_derivation_hash(
      contract = "source-mask-workflow-v1", dataset_id = workflow$dataset_id,
      collection_seal = collection_seal, source = workflow$asset_name, plan = plan)
    tracking <- .imaging_tracking_create("mask_root", workflow$derivation_hash)
    workflow$tracking_id <- tracking$tracking_id
    if (!isTRUE(tracking$is_done))
      dsHPC::hpcTrackingFinishInternal(tracking$tracking_id, success = TRUE)
  }
  record <- workflow[intersect(c("dataset_id", "collection_seal", "tracking_id",
    "output_asset_kind", "derivation_hash", "asset_name", "plan"), names(workflow))]
  record$action <- if (identical(workflow$action, "source_asset")) "source_asset" else "tracking"
  path <- .imaging_plan_record_path(workflow$tracking_id)
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE, mode = "0700")
  # A tracking root binds a derivation. Concurrent submissions write the same
  # immutable receipt; a different receipt is an integrity failure.
  encoded <- as.character(jsonlite::toJSON(record, auto_unbox = TRUE, null = "null"))
  if (file.exists(path) && !identical(paste(readLines(path, warn = FALSE), collapse = ""), encoded))
    stop("Imaging plan recovery identity changed.", call. = FALSE)
  temporary <- tempfile(".plan-", tmpdir = dirname(path))
  on.exit(unlink(temporary), add = TRUE)
  writeLines(encoded, temporary)
  Sys.chmod(temporary, "0600")
  if (!file.rename(temporary, path)) stop("Could not save imaging plan recovery state.", call. = FALSE)
  entry$workflow <- workflow
  workflows[[reference$capability]] <- entry
  reference
}

.imaging_recover_plan_workflow <- function(tracking_id, handle_symbol, owner_env) {
  record <- jsonlite::fromJSON(.imaging_plan_record_path(tracking_id), simplifyVector = FALSE)
  if (!identical(record$tracking_id, tracking_id) ||
      !record$action %in% c("tracking", "source_asset") ||
      !record$plan$operation %in% c("radiomics", "segmentation", "foundation_model"))
    stop("Shared imaging workflow is unavailable.", call. = FALSE)
  authorized <- .authorized_imaging_dataset(handle_symbol, record$dataset_id, owner_env = owner_env)
  if (!identical(.imaging_authorized_collection_seal(authorized), record$collection_seal))
    stop("Shared imaging workflow is unavailable.", call. = FALSE)
  status <- dsHPC::hpcTrackingStatusInternal(tracking_id)
  if (!identical(status$tracking_id, tracking_id))
    stop("Shared imaging workflow is unavailable.", call. = FALSE)
  if (record$action == "source_asset") {
    .imaging_reference_asset(authorized, record$asset_name)
  } else if (isTRUE(status$is_done)) {
    asset <- tryCatch(.imaging_workflow_shared_asset(record), error = function(e) NULL)
    record$action <- "terminal"
    record$state <- if (is.null(asset)) "FAILED" else "PUBLISHED"
    record$asset_id <- asset
  }
  .register_imaging_workflow(record, owner_env)
}
