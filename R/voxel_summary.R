# ROI statistics are computed during voxel extraction and retained at the site.
# Loading exposes patient measurements to ASSIGN only; dsBase does the statistics.
.imaging_map_measurements <- function(authorized, asset) {
  doc <- tryCatch(.imaging_voxel_manifest(asset$path_or_root,
    sample_ids = authorized$privacy_roster$sample_ids, verify_values = TRUE),
    error = function(e) stop("Voxel measurements are unavailable.", call. = FALSE))
  rows <- lapply(doc$samples, function(sample) {
    row <- list(sample_id = sample$sample_id)
    for (feature in names(sample$maps)) for (statistic in c("mean", "q25", "q50", "q75")) {
      row[[paste(feature, statistic, sep = "_")]] <- sample$maps[[feature]]$roi[[statistic]] %||% NA_real_
    }
    as.data.frame(row, check.names = FALSE, stringsAsFactors = FALSE)
  })
  data <- do.call(rbind, rows)
  names(data)[1L] <- authorized$privacy$id_col
  .assert_feature_asset_privacy(data, authorized, "voxel measurements")
  data
}
