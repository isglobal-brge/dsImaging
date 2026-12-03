# Analyst acceptance: only exported client APIs after normal DSI login.
voxel_submit <- function(conns) {
  study <- dsImagingClient::ds.imaging.open(conns, resource = "images", symbol = "img")
  plan <- study$radiomics(masks = "masks", profile = "voxel_map_firstorder:v1",
    settings = list(kernel_radius = 2L, voxel_batch = 32L,
      parameters = list(featureClass = list(firstorder = c("Mean", "Entropy")))), batch_size = 2L)
  checked <- plan$check()
  stopifnot(checked$ready, checked$scientific_agreement)
  list(study = study, run = plan$submit())
}

voxel_complete <- function(conns, run) {
  status <- run$status()
  stopifnot(all(vapply(status, function(x) identical(x$state, "PUBLISHED"), logical(1))))
  dsImagingClient::ds.imaging.reference(conns, symbol = "maps", asset = status)
  run$assign("roi")
  list(status = status, recovery = run$reference(),
    catalog = dsImagingClient::ds.imaging.catalog(conns))
}

voxel_summary <- function(conns) {
  stats::setNames(lapply(names(conns), function(site) vapply(c("mean", "q25", "q50", "q75"),
    function(statistic) dsBaseClient::ds.mean(paste0("roi$original_firstorder_Mean_", statistic),
      type="split", datasources=conns[site])$Mean.by.Study[1,1], numeric(1))), names(conns))
}

voxel_other_submit <- function(conns, study) {
  profile <- dsImagingClient::ds.imaging.radiomics.profile.voxel_firstorder(
    kernel_radius = 1L, voxel_batch = 32L,
    parameters = list(featureClass = list(firstorder = "Mean")))
  direct <- dsImagingClient::ds.imaging.radiomics.extract(conns,
    mask_asset = "masks", profile = profile, symbol = "direct_voxel")
  segmenter <- dsImagingClient::ds.imaging.segmenter.ct_lung_threshold(min_voxels = 1L)
  collection <- study$radiomics(segmenter = segmenter, profile = profile, batch_size = 2L)$submit()
  chained <- dsImagingClient::ds.imaging.radiomics.segment_and_extract(conns,
    segmenter = segmenter, profile = profile, timeout = 0, symbol = "chained_voxel")
  list(direct = direct, collection = collection, chained = chained)
}

voxel_tampered <- function(conns, status) {
  reference <- tryCatch({dsImagingClient::ds.imaging.reference(conns,
    "tampered_maps", asset = status); NULL}, error = conditionMessage)
  stopifnot(!is.null(reference), grepl("failed or returned no ACK", reference))
  assignment <- tryCatch({dsImagingClient::ds.imaging.assign(status,
    "tampered_roi", datasources=conns); NULL}, error=conditionMessage)
  stopifnot(!is.null(assignment))
  messages <- list(reference=reference, assignment=assignment)
  encoded <- jsonlite::toJSON(messages, auto_unbox = TRUE)
  stopifnot(!grepl("[.]nii|/[[:alnum:]_.-]+/|scan_0|person_0|source_geometry|file_integrity", encoded),
    !grepl('"(/|[[:alpha:]]:)', encoded))
  messages
}
