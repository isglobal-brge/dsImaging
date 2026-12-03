# Frozen, administrator-owned evaluation contracts. Nothing in this file is a
# DataSHIELD assignment method. The SQLite ledger deliberately outlives sessions.

.imaging_evaluation_id <- function(value) {
  if (!is.character(value) || length(value) != 1L || is.na(value) ||
      !identical(.safe_public_identifier(value), value)) {
    stop("A public evaluation identifier is required.", call. = FALSE)
  }
  value
}

.imaging_evaluation_schema <- function(db) {
  DBI::dbExecute(db, "CREATE TABLE IF NOT EXISTS imaging_evaluations (
    evaluation_id TEXT PRIMARY KEY, dataset_id TEXT NOT NULL UNIQUE,
    contract_sha256 TEXT NOT NULL, snapshot BLOB NOT NULL)")
  DBI::dbExecute(db, "CREATE TABLE IF NOT EXISTS imaging_evaluation_patients (
    patient_sha256 TEXT NOT NULL, evaluation_id TEXT NOT NULL,
    PRIMARY KEY (patient_sha256, evaluation_id))")
  invisible(TRUE)
}

.imaging_evaluation_hash <- function(value) {
  digest::digest(value, algo = "sha256", serialize = TRUE)
}

.imaging_evaluation_policy <- function(policy = list()) {
  defaults <- list(min_cases = 10L, min_controls = 10L,
    min_group = 10L, min_events = 5L, km_probability_step = 0.05)
  if (!is.list(policy) || (length(policy) && (is.null(names(policy)) ||
      anyDuplicated(names(policy)) || any(!names(policy) %in% names(defaults))))) {
    stop("Invalid evaluation disclosure policy.", call. = FALSE)
  }
  defaults[names(policy)] <- policy
  for (key in c("min_cases", "min_controls", "min_group", "min_events")) {
    value <- defaults[[key]]
    if (!is.numeric(value) || length(value) != 1L || is.na(value) ||
        !is.finite(value) || value != floor(value) || value < 3L ||
        value > .Machine$integer.max) {
      stop("Evaluation count gates must be integers of at least three.",
           call. = FALSE)
    }
    defaults[[key]] <- as.integer(value)
  }
  step <- defaults$km_probability_step
  if (!is.numeric(step) || length(step) != 1L || is.na(step) ||
      !is.finite(step) || step < 0.05 || step > 0.25 ||
      abs(1 / step - round(1 / step)) > 1e-8) {
    stop("KM probability rounding must divide one and be between .05 and .25.",
         call. = FALSE)
  }
  defaults
}

.imaging_evaluation_risk <- function(authorized, asset_id) {
  db <- .asset_db_connect()
  on.exit(.asset_db_close(db))
  asset <- .resolve_asset_by_id_or_alias(db, authorized$dataset_id,
    asset_id, authorized = authorized)
  if (is.null(asset) || !identical(asset$kind, "embedding_table")) {
    stop("An admitted foundation-model asset is required.", call. = FALSE)
  }
  provenance <- tryCatch(jsonlite::fromJSON(asset$provenance_json,
    simplifyVector = FALSE), error = function(e) NULL)
  if (!is.list(provenance) || !identical(provenance$runner, "foundation_model")) {
    stop("An admitted foundation-model asset is required.", call. = FALSE)
  }
  profile <- .imaging_evaluation_id(provenance$profile)
  valid_hash <- function(value) is.character(value) && length(value) == 1L &&
    !is.na(value) && grepl("^[0-9a-f]{64}$", value)
  if (!valid_hash(provenance$model_content_sha256) ||
      !valid_hash(provenance$preprocessing_sha256)) {
    stop("Portable foundation-model and preprocessing identities are required.",
         call. = FALSE)
  }
  data <- .read_feature_asset(asset, authorized$dataset_id, resolved = authorized)
  .assert_feature_asset_privacy(data, authorized, "Foundation-model evaluation")
  roster <- .validate_imaging_privacy_roster(authorized$privacy_roster)
  if (any(roster$unit_multiplicity != 1L)) {
    stop("Evaluation requires one admitted observation per patient.", call. = FALSE)
  }
  score <- data$risk_score
  if (!is.numeric(score) || length(score) != nrow(data) || anyNA(score) ||
      any(!is.finite(score)) || any(score < 0 | score > 1)) {
    stop("Foundation-model risk scores are unavailable.", call. = FALSE)
  }
  ids <- .canonical_imaging_privacy_ids(data[[authorized$privacy$id_col]])
  index <- order(ids, method = "radix")
  data <- data[index, , drop = FALSE]
  rownames(data) <- NULL
  list(asset_id = asset$asset_id, score = unname(score[index]),
    sample_id = unname(ids[index]), asset_sha256 = .imaging_evaluation_hash(data),
    provenance_sha256 = .imaging_evaluation_hash(provenance),
    profile = profile, standin = isTRUE(provenance$standin),
    model_content_sha256 = provenance$model_content_sha256,
    preprocessing_sha256 = provenance$preprocessing_sha256)
}

.imaging_evaluation_column <- function(data, column, binary = FALSE) {
  if (!is.character(column) || length(column) != 1L || is.na(column) ||
      !column %in% names(data)) stop("A frozen outcome column is missing.", call. = FALSE)
  value <- data[[column]]
  if (is.logical(value)) value <- as.integer(value)
  if (!is.numeric(value) || anyNA(value) || any(!is.finite(value)) ||
      (binary && any(!value %in% c(0, 1)))) {
    stop("Frozen outcomes must be complete finite numeric values.", call. = FALSE)
  }
  as.numeric(value)
}

#' Freeze a server-owned foundation-model evaluation
#'
#' Administrator API, deliberately absent from the DataSHIELD method allowlist.
#' Freeze a complete patient roster, server-only foundation-model asset, outcomes,
#' cutpoint, and disclosure policy before analysts request any statistic. One
#' immutable contract is permitted per dataset. Overlapping patient rosters in
#' another registration are rejected, including after process restart.
#'
#' @param handle_symbol Initialized imaging handle in \code{owner_env}.
#' @param evaluation_id Public identifier used by analysts.
#' @param risk_asset Published foundation-model asset id or alias.
#' @param outcomes Administrator-supplied data.frame, one row per admitted patient.
#' @param id_col Column of admitted sample identifiers in \code{outcomes}.
#' @param endpoint_col Binary endpoint column; one denotes the adverse endpoint.
#' @param time_col,event_col Follow-up duration and event indicator columns.
#'   Set both to NULL for an AUC-only contract.
#' @param cutpoint Frozen risk threshold; high risk means strictly greater.
#' @param time_grid Up to twelve fixed positive times for KM; NULL disables KM.
#' @param protocol_id Public, prespecified protocol identifier, shared across sites.
#' @param eligibility \code{"complete"} retains every row; \code{"pai_730d"}
#'   excludes event-free follow-up below 730 days and defines the adverse endpoint
#'   as duration strictly below 730 days. It uses this same roster for all metrics.
#' @param time_unit Public unit identifier. Pai eligibility requires \code{"days"}.
#' @param policy List of minimum cases, controls, group size, events per group and
#'   KM probability rounding. Defaults are 10, 10, 10, 5 and .05 respectively;
#'   count gates cannot be below three or the current node's nfilter floor.
#' @param owner_env Server environment owning the authorized imaging handle.
#' @return Invisibly the public evaluation identifier. No patient data are returned.
#' @export
imaging_evaluation_register <- function(handle_symbol, evaluation_id, risk_asset,
    outcomes, id_col = "sample_id", endpoint_col = "endpoint", time_col = "time",
    event_col = "event", cutpoint = 0.460321433153684, time_grid = NULL,
    protocol_id = "pai_ct_validation", eligibility = c("complete", "pai_730d"),
    time_unit = "days", policy = list(), owner_env = parent.frame()) {
  evaluation_id <- .imaging_evaluation_id(evaluation_id)
  protocol_id <- .imaging_evaluation_id(protocol_id)
  time_unit <- .imaging_evaluation_id(time_unit)
  eligibility <- match.arg(eligibility)
  if (eligibility == "pai_730d" && time_unit != "days")
    stop("Pai eligibility requires follow-up in days.", call. = FALSE)
  policy <- .imaging_evaluation_policy(policy)
  if (!is.numeric(cutpoint) || length(cutpoint) != 1L || is.na(cutpoint) ||
      !is.finite(cutpoint) || cutpoint < 0 || cutpoint > 1) {
    stop("A frozen probability cutpoint is required.", call. = FALSE)
  }
  if (is.null(time_grid)) time_grid <- numeric()
  if (!is.numeric(time_grid) || anyNA(time_grid) || any(!is.finite(time_grid)) ||
      length(time_grid) > 12L || any(time_grid <= 0) ||
      any(diff(time_grid) <= 0)) stop("Invalid fixed KM time grid.", call. = FALSE)
  authorized <- .authorized_imaging_dataset(handle_symbol, owner_env = owner_env)
  risk <- .imaging_evaluation_risk(authorized, risk_asset)
  if (!is.data.frame(outcomes) || anyDuplicated(names(outcomes)) ||
      !is.character(id_col) || length(id_col) != 1L || is.na(id_col) ||
      !id_col %in% names(outcomes)) {
    stop("A complete administrator-owned outcome table is required.", call. = FALSE)
  }
  ids <- .canonical_imaging_privacy_ids(outcomes[[id_col]])
  .assert_exact_imaging_roster(ids, authorized$privacy_roster,
    context = "Frozen evaluation outcomes")
  outcomes <- outcomes[match(risk$sample_id, ids), , drop = FALSE]
  survival_available <- !is.null(time_col) && !is.null(event_col)
  if (is.null(time_col) != is.null(event_col) ||
      (eligibility == "pai_730d" && !survival_available))
    stop("A survival contract requires both duration and event columns.", call. = FALSE)
  duration <- if (survival_available) .imaging_evaluation_column(outcomes, time_col) else
    rep(NA_real_, nrow(outcomes))
  if (survival_available && any(duration < 0))
    stop("Follow-up duration cannot be negative.", call. = FALSE)
  event <- if (survival_available) .imaging_evaluation_column(outcomes, event_col,
    binary = TRUE) else rep(NA_real_, nrow(outcomes))
  endpoint <- if (eligibility == "pai_730d") as.numeric(duration < 730) else
    .imaging_evaluation_column(outcomes, endpoint_col, binary = TRUE)
  eligible <- if (eligibility == "pai_730d") !(event == 0 & duration < 730) else
    rep(TRUE, length(duration))
  data <- data.frame(sample_id = risk$sample_id, risk_score = risk$score,
    endpoint = endpoint, time = duration, event = event, eligible = eligible,
    stringsAsFactors = FALSE)
  roster <- .validate_imaging_privacy_roster(authorized$privacy_roster)
  patient_ids <- unname(roster$privacy_ids[match(risk$sample_id, roster$sample_ids)])
  public <- list(protocol_id = protocol_id, profile = risk$profile,
    standin = risk$standin, model_content_sha256 = risk$model_content_sha256,
    preprocessing_sha256 = risk$preprocessing_sha256,
    cutpoint = as.numeric(cutpoint), eligibility = eligibility, time_unit = time_unit,
    survival_available = survival_available,
    time_grid = as.numeric(time_grid), definition_version = "dsimaging-evaluation-v1")
  snapshot <- list(version = 1L, evaluation_id = evaluation_id,
    dataset_id = authorized$dataset_id,
    collection_seal = .imaging_authorized_collection_seal(authorized),
    sample_id = risk$sample_id, patient_id = patient_ids,
    risk_asset = risk$asset_id, risk_sha256 = risk$asset_sha256,
    provenance_sha256 = risk$provenance_sha256, public = public,
    policy = policy, data = data)
  fingerprint <- .imaging_evaluation_hash(snapshot)
  patient_hashes <- vapply(sort(unique(patient_ids), method = "radix"),
    .imaging_evaluation_hash, character(1))
  db <- .asset_db_connect()
  on.exit(.asset_db_close(db))
  .imaging_evaluation_schema(db)
  DBI::dbExecute(db, "BEGIN IMMEDIATE")
  committed <- FALSE
  on.exit(if (!committed) try(DBI::dbRollback(db), silent = TRUE), add = TRUE)
  existing <- DBI::dbGetQuery(db, "SELECT evaluation_id, contract_sha256
    FROM imaging_evaluations WHERE evaluation_id = ? OR dataset_id = ?",
    params = list(evaluation_id, authorized$dataset_id))
  if (nrow(existing)) {
    if (nrow(existing) != 1L || !identical(existing$evaluation_id, evaluation_id) ||
        !identical(existing$contract_sha256, fingerprint)) {
      stop("The evaluation ledger already freezes this dataset or identifier; changes are forbidden.",
           call. = FALSE)
    }
  } else {
    previous <- DBI::dbGetQuery(db,
      "SELECT DISTINCT patient_sha256 FROM imaging_evaluation_patients")$patient_sha256
    if (any(patient_hashes %in% previous)) {
      stop("Overlapping evaluation rosters are forbidden by the persistent disclosure ledger.",
           call. = FALSE)
    }
    DBI::dbExecute(db, "INSERT INTO imaging_evaluations
      (evaluation_id, dataset_id, contract_sha256, snapshot) VALUES (?, ?, ?, ?)",
      params = list(evaluation_id, authorized$dataset_id, fingerprint,
        list(serialize(snapshot, NULL, version = 3))))
    DBI::dbAppendTable(db, "imaging_evaluation_patients", data.frame(
      patient_sha256 = patient_hashes, evaluation_id = evaluation_id,
      stringsAsFactors = FALSE))
  }
  DBI::dbCommit(db)
  committed <- TRUE
  invisible(evaluation_id)
}

.imaging_evaluation_resolve <- function(authorized, evaluation_id) {
  db <- .asset_db_connect()
  on.exit(.asset_db_close(db))
  .imaging_evaluation_schema(db)
  rows <- DBI::dbGetQuery(db, "SELECT contract_sha256, snapshot
    FROM imaging_evaluations WHERE evaluation_id = ? AND dataset_id = ?",
    params = list(evaluation_id, authorized$dataset_id))
  if (nrow(rows) != 1L) stop("Frozen evaluation unavailable.", call. = FALSE)
  entry <- unserialize(rows$snapshot[[1L]])
  if (!identical(.imaging_evaluation_hash(entry), rows$contract_sha256[[1L]]) ||
      !identical(entry$collection_seal, .imaging_authorized_collection_seal(authorized)))
    stop("Frozen evaluation unavailable.", call. = FALSE)
  roster <- .validate_imaging_privacy_roster(authorized$privacy_roster)
  .assert_exact_imaging_roster(entry$sample_id, roster,
    context = "Frozen evaluation")
  patients <- unname(roster$privacy_ids[match(entry$sample_id, roster$sample_ids)])
  if (!identical(entry$patient_id, patients))
    stop("Frozen evaluation unavailable.", call. = FALSE)
  risk <- .imaging_evaluation_risk(authorized, entry$risk_asset)
  if (!identical(risk$asset_sha256, entry$risk_sha256) ||
      !identical(risk$provenance_sha256, entry$provenance_sha256))
    stop("Frozen evaluation unavailable.", call. = FALSE)
  entry
}
