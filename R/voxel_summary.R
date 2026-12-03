.imaging_map_summary_schema <- function(db) {
  DBI::dbExecute(db, "CREATE TABLE IF NOT EXISTS imaging_map_summaries (
    summary_id TEXT PRIMARY KEY, dataset_id TEXT NOT NULL UNIQUE,
    contract_sha256 TEXT NOT NULL, snapshot BLOB NOT NULL)")
  DBI::dbExecute(db, "CREATE TABLE IF NOT EXISTS imaging_map_summary_patients (
    patient_sha256 TEXT PRIMARY KEY, summary_id TEXT NOT NULL)")
}

.imaging_map_summary_source <- function(authorized, asset_id, verify_values = FALSE) {
  selected <- .imaging_reference_asset(authorized, asset_id)
  if (!identical(selected$kind, "voxel_map_root")) stop("A voxel map asset is required.")
  root <- selected$asset$path_or_root
  doc <- .imaging_voxel_manifest(root, sample_ids = authorized$privacy_roster$sample_ids,
    verify_values = verify_values)
  list(doc = doc, identity = selected$identity,
    hash = digest::digest(file = file.path(root, "dsimaging_output_manifest.json"), algo = "sha256"))
}

#' Freeze a voxel-map ROI summary protocol (administrator only)
#'
#' Registers a complete admitted roster and selected measurements. Repeated
#' scans are averaged within each patient before the site mean is calculated.
#' A persistent ledger refuses changed or overlapping registrations, including
#' aliases. This is a local administrator API, never a DataSHIELD method.
#' @param summary_id Public protocol identifier.
#' @param handle_symbol Authorized imaging handle in owner_env.
#' @param map_asset Opaque voxel_map_root asset identifier.
#' @param features Public feature names to freeze together.
#' @param statistics Fixed within-ROI statistics: mean, q25, q50, q75.
#' @param owner_env Server session environment containing the handle.
#' @param min_patients Minimum distinct patients, at least 3; default 10.
#' @param min_distinct Minimum distinct patient values, at least 3.
#' @param max_fraction Maximum single-patient share of absolute contributions,
#'   no greater than 0.5. Zero totals and missing measurements are suppressed.
#' @return Invisibly the registered protocol identifier.
#' @export
imaging_map_summary_register <- function(summary_id, handle_symbol, map_asset,
    features, statistics = c("mean", "q25", "q50", "q75"), owner_env = parent.frame(),
    min_patients = 10L, min_distinct = 3L, max_fraction = 0.5) {
  summary_id <- .imaging_evaluation_id(summary_id)
  if (!is.character(features) || !length(features) || anyNA(features) || anyDuplicated(features) ||
      any(!grepl("^[a-zA-Z0-9_-]+$", features)) || !is.character(statistics) ||
      !length(statistics) || anyNA(statistics) || anyDuplicated(statistics) ||
      any(!statistics %in% c("mean", "q25", "q50", "q75"))) stop("Invalid fixed ROI measurements.")
  policy <- list(min_patients = .imaging_scalar_number(min_patients, "min_patients", 3, 1e6, TRUE),
    min_distinct = .imaging_scalar_number(min_distinct, "min_distinct", 3, 1e6, TRUE),
    max_fraction = .imaging_scalar_number(max_fraction, "max_fraction", .Machine$double.eps, 0.5))
  authorized <- .authorized_imaging_dataset(handle_symbol, owner_env = owner_env)
  source <- .imaging_map_summary_source(authorized, map_asset, verify_values = TRUE)
  if (any(!features %in% names(source$doc$samples[[1L]]$maps))) stop("Requested voxel feature is unavailable.")
  roster <- .validate_imaging_privacy_roster(authorized$privacy_roster)
  data <- do.call(rbind, lapply(source$doc$samples, function(sample) {
    patient <- roster$privacy_ids[match(sample$sample_id, roster$sample_ids)]
    do.call(rbind, lapply(features, function(feature) {
      values <- sample$maps[[feature]]$roi
      data.frame(patient = patient, feature = feature, statistic = statistics,
        value = vapply(statistics, function(statistic) values[[statistic]] %||% NA_real_, numeric(1)))
    }))
  }))
  entry <- list(version = 1L, summary_id = summary_id, dataset_id = authorized$dataset_id,
    collection_seal = .imaging_authorized_collection_seal(authorized),
    roster = roster, map_asset = map_asset, source_identity = source$identity,
    manifest_hash = source$hash, settings_hash = source$doc$effective_settings_hash,
    features = features, statistics = statistics, policy = policy, data = data)
  hash <- .imaging_evaluation_hash(entry)
  patients <- vapply(sort(unique(roster$privacy_ids)), .imaging_evaluation_hash, character(1))
  db <- .asset_db_connect()
  on.exit(.asset_db_close(db))
  .imaging_map_summary_schema(db)
  DBI::dbExecute(db, "BEGIN IMMEDIATE")
  committed <- FALSE
  on.exit(if (!committed) try(DBI::dbRollback(db), silent = TRUE), add = TRUE)
  existing <- DBI::dbGetQuery(db, "SELECT summary_id, contract_sha256 FROM imaging_map_summaries
    WHERE summary_id = ? OR dataset_id = ?", params = list(summary_id, authorized$dataset_id))
  if (nrow(existing)) {
    if (nrow(existing) != 1L || !identical(existing$summary_id, summary_id) ||
        !identical(existing$contract_sha256, hash)) stop("The ROI disclosure ledger forbids changed registrations.")
  } else {
    previous <- DBI::dbGetQuery(db, "SELECT patient_sha256 FROM imaging_map_summary_patients")$patient_sha256
    if (any(patients %in% previous)) stop("The ROI disclosure ledger forbids overlapping rosters.")
    DBI::dbExecute(db, "INSERT INTO imaging_map_summaries VALUES (?, ?, ?, ?)",
      params = list(summary_id, authorized$dataset_id, hash, list(serialize(entry, NULL, version = 3))))
    DBI::dbAppendTable(db, "imaging_map_summary_patients", data.frame(
      patient_sha256 = patients, summary_id = summary_id))
  }
  DBI::dbCommit(db); committed <- TRUE
  invisible(summary_id)
}

.imaging_map_summary_compute <- function(entry) {
  floor <- max(entry$policy$min_patients, .get_nfilter_subset(), .get_nfilter_tab(),
    .normalise_nfilter_threshold(getOption("nfilter.subset", getOption("default.nfilter.subset", 3L))),
    .normalise_nfilter_threshold(getOption("nfilter.tab", getOption("default.nfilter.tab", 3L))))
  # Never use the number of voxels or scans as the number of privacy units.
  if (length(unique(entry$roster$privacy_ids)) < floor || any(!is.finite(entry$data$value)))
    return(list(status = "suppressed"))
  rows <- list()
  for (feature in entry$features) for (statistic in entry$statistics) {
    selected <- entry$data[entry$data$feature == feature & entry$data$statistic == statistic, ]
    values <- vapply(split(selected$value, selected$patient), mean, numeric(1))
    total <- sum(abs(values))
    if (length(values) < floor || length(unique(values)) < entry$policy$min_distinct ||
        !is.finite(total) || total == 0 || max(abs(values)) / total > entry$policy$max_fraction)
      return(list(status = "suppressed"))
    rows[[length(rows) + 1L]] <- data.frame(feature = feature, roi_statistic = statistic,
      patient_mean = mean(values), stringsAsFactors = FALSE)
  }
  list(status = "ok", definition = "mean_of_patient_means_of_scan_roi_statistics_v1",
    effective_settings_fingerprint = entry$settings_hash, estimates = do.call(rbind, rows))
}

#' Release a frozen, patient-gated voxel-map ROI summary
#' @param handle_symbol Authorized imaging handle symbol.
#' @param summary_id Administrator-registered public protocol identifier.
#' @return Only gated site means of fixed patient ROI measurements, or suppressed.
#' @export
imagingMapSummaryDS <- function(handle_symbol, summary_id) {
  .dsimaging_require_literal_arguments()
  owner_env <- parent.frame()
  entry <- tryCatch({
    summary_id <- .imaging_evaluation_id(summary_id)
    authorized <- .authorized_imaging_dataset(handle_symbol, owner_env = owner_env)
    db <- .asset_db_connect()
    on.exit(.asset_db_close(db))
    .imaging_map_summary_schema(db)
    row <- DBI::dbGetQuery(db, "SELECT contract_sha256, snapshot FROM imaging_map_summaries
      WHERE summary_id = ? AND dataset_id = ?", params = list(summary_id, authorized$dataset_id))
    if (nrow(row) != 1L) stop("Unavailable")
    value <- unserialize(row$snapshot[[1L]])
    if (!identical(.imaging_evaluation_hash(value), row$contract_sha256[[1L]]) ||
        !identical(value$collection_seal, .imaging_authorized_collection_seal(authorized)) ||
        !.same_imaging_privacy_roster(value$roster, authorized$privacy_roster)) stop("Unavailable")
    source <- .imaging_map_summary_source(authorized, value$map_asset)
    if (!identical(source$hash, value$manifest_hash) ||
        !identical(source$identity, value$source_identity)) stop("Unavailable")
    value
  }, error = function(e) NULL)
  if (is.null(entry)) stop("Voxel summary is unavailable or unauthorized.", call. = FALSE)
  .imaging_map_summary_compute(entry)
}
