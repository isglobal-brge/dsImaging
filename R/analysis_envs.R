# Optional environments are administrator-prepared capabilities. Discovery is
# pure R: it never imports Python, installs packages, or starts dsHPC.

#' List imaging runtime preparation status (administrator view)
#' @return A data frame of capability states and private interpreter locations.
#' @export
list_imaging_analysis_envs <- function() {
  rows <- doctor()
  rows$framework <- ifelse(rows$id == "radiomics-cpu", "radiomics",
    chartr("-", "_", rows$id))
  rows$python <- vapply(rows$id, .imaging_capability_python, character(1))
  rows
}

#' @rdname list_imaging_analysis_envs
#' @export
list_radiomics_envs <- function() list_imaging_analysis_envs()

.imaging_env_import_ok <- function(framework) {
  capability <- switch(framework, radiomics = "radiomics-cpu",
    seg_monai = .imaging_capabilities_for_runner("monai_bundle_infer"),
    "segmentation-cpu")
  isTRUE(.imaging_capability_status(capability)$validated)
}
.radiomics_env_import_ok <- function(framework) .imaging_env_import_ok(framework)

.imaging_runner_health <- function() {
  home <- .imaging_compute_home()
  expected <- c("pyradiomics_extract", "lungmask_infer", "ct_lung_threshold",
    "totalsegmentator_infer", "totalsegmentator_v1_infer", "nnunetv2_predict", "monai_bundle_infer",
    "dicom_convert", "dsimaging_image_preprocess", "mask_ops", "imaging_qc_metrics",
    "rt_convert", "rt_dose_plan", "imaging_qc_visuals", "image_spatial", "wsi_tile",
    "image_embeddings", "foundation_model")
  path <- file.path(home, "runners", paste0(expected, ".yml"))
  statuses <- stats::setNames(lapply(.imaging_capability_ids, .imaging_capability_status),
    .imaging_capability_ids)
  data.frame(runner = expected, path = path, present = file.exists(path),
    ready = vapply(expected, function(runner) {
      id <- .imaging_capabilities_for_runner(runner)
      row <- statuses[[id]]
      receipt <- .imaging_capability_receipt(id)
      isTRUE(row$ready) && runner %in% unlist(receipt$runners, use.names = FALSE)
    }, logical(1)), stringsAsFactors = FALSE)
}
.radiomics_runner_health <- function() .imaging_runner_health()
