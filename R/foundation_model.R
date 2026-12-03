# Frozen CT foundation-model capability. No individual row is an aggregate result.

.foundation_profiles <- c("pai_ct_research_sitk_v1", "pai_ct_historical_a21", "pai_ct_current_1f1c0c8",
                          "pai_ct_synthetic_v1")

.foundation_profile <- function(profile = "pai_ct_research_sitk_v1") {
  if (!is.character(profile) || length(profile) != 1L || is.na(profile) ||
      !profile %in% .foundation_profiles) stop("Unknown foundation-model profile.", call. = FALSE)
  path <- system.file("foundation-profiles", paste0(profile, ".json"), package = "dsImaging")
  if (!nzchar(path)) stop("Foundation profile is unavailable.", call. = FALSE)
  jsonlite::fromJSON(path, simplifyVector = FALSE)
}

.foundation_outputs <- function() list(
  features = dsHPC::ds_output("features.csv", "table", "pai_foundation_features_v1"),
  provenance = dsHPC::ds_output("foundation_summary.json", "json", "pai_foundation_provenance_v1"))

.foundation_runner <- function() {
  receipt <- .imaging_capability_receipt("foundation-model")
  if (is.null(receipt) || !isTRUE(receipt$validated))
    stop("Prepare the foundation-model capability before registering its runner.", call. = FALSE)
  synthetic <- identical(receipt$variant, "synthetic")
  dsHPC::ds_runner("foundation_model", command = receipt$python,
    args = c(system.file("python", "dsimaging_foundation.py", package = "dsImaging"),
      "--request", "{request_file}", "--output", "{output_dir}"),
    params = list(profile = dsHPC::ds_param("string", required = TRUE,
      enum = if (synthetic) "pai_ct_synthetic_v1" else
        setdiff(.foundation_profiles, "pai_ct_synthetic_v1"))),
    inputs = c(list(patches = dsHPC::ds_input("foundation_patches")),
      if (!synthetic) list(model_manifest = dsHPC::ds_input("json"),
        model_registry = dsHPC::ds_input("json"), encoder = dsHPC::ds_input("model_weights"),
        head = dsHPC::ds_input("model_weights"))),
    outputs = .foundation_outputs(),
    resources = list(memory_mb = if (synthetic) 256L else 8192L,
      cpu_slots = if (synthetic) 1L else 2L), timeout_secs = 900L)
}

.register_foundation_model_runners <- function() {
  receipt <- .imaging_capability_receipt("foundation-model")
  if (is.null(receipt) || !isTRUE(receipt$validated)) return(invisible(NULL))
  dsHPC::register_dshpc_runner(.foundation_runner(), overwrite = TRUE)
  invisible(TRUE)
}

.register_foundation_model_publishers <- function() {
  dsHPC::register_dshpc_publisher("imaging_foundation", .foundation_publish,
    interface = "v2", validator = .foundation_validate)
  invisible(TRUE)
}

.foundation_context_path <- function(id) {
  if (!is.character(id) || length(id) != 1L || is.na(id) ||
      !grepl("^[a-f0-9]{32}$", id)) stop("Invalid foundation context.", call. = FALSE)
  file.path(.imaging_analysis_home(), "foundation", "contexts", paste0(id, ".json"))
}

.foundation_context <- function(context) {
  metadata <- context$metadata
  if (!identical(sort(names(metadata)), c("context_id", "context_sha256")))
    stop("Foundation publication context is invalid.", call. = FALSE)
  path <- .foundation_context_path(metadata$context_id)
  if (.imaging_runner_path_is_symlink(path) || !file.exists(path) ||
      !identical(digest::digest(file = path, algo = "sha256"), metadata$context_sha256))
    stop("Foundation publication context integrity failed.", call. = FALSE)
  document <- jsonlite::fromJSON(path, simplifyVector = FALSE)
  if (!identical(document$schema_version, 1L) ||
      !identical(document$preprocessing_sha256, .foundation_profile(document$profile)$preprocessing_sha256))
    stop("Foundation publication profile is invalid.", call. = FALSE)
  document
}

.foundation_inputs <- function(authorized, image_asset) {
  snapshot <- .validate_imaging_collection_snapshot(authorized$collection_snapshot %||%
    authorized$handle$collection_snapshot)
  metadata <- .snapshot_read_table(authorized$manifest$metadata, authorized$backend, "metadata")
  if (!identical(metadata$sha256, snapshot$artifacts$metadata$sha256))
    stop("Admitted tumour-seed metadata changed.", call. = FALSE)
  tab <- metadata$data
  id_col <- authorized$privacy$id_col %||% "sample_id"
  required <- c(id_col, "modality", "seed_role", "coordX", "coordY", "coordZ")
  if (!all(required %in% names(tab)) || anyNA(tab[, required]) ||
      any(tab$modality != "CT") || !all(tab$seed_role %in% c("tumour_seed", "tumour_centroid")) ||
      !all(vapply(tab[, c("coordX", "coordY", "coordZ"), drop = FALSE], is.numeric, logical(1))) ||
      any(!is.finite(as.matrix(tab[, c("coordX", "coordY", "coordZ"), drop = FALSE]))))
    stop("Foundation inputs require admitted CT and finite tumour seeds in LPS millimetres.", call. = FALSE)
  tab$sample_id <- tab[[id_col]]
  worker_manifest <- .imaging_worker_manifest(authorized, asset_names = image_asset)
  map <- .imaging_worker_collection_map(authorized, worker_manifest)
  records <- map$records_by_asset[[image_asset]]
  if (is.null(records) || !length(records) ||
      any(!vapply(records, function(x) identical(x$source_kind, "single_file"), logical(1))))
    stop("Foundation inputs require admitted native CT volumes; convert DICOM locally first.", call. = FALSE)
  ids <- vapply(records, `[[`, character(1), "sample_id")
  .assert_exact_imaging_roster(ids, authorized$privacy_roster, context = "Foundation input")
  tab <- tab[match(ids, tab$sample_id), , drop = FALSE]
  if (anyNA(tab$sample_id)) stop("Tumour seeds do not cover the admitted roster.", call. = FALSE)
  list(data = tab, records = records, ids = ids, manifest = worker_manifest, map = map)
}

# Called inside an authorized domain method. Patient identifiers, source paths,
# seeds and the inverse token map remain under the site's private context root.
.foundation_prepare <- function(authorized, profile, image_asset = "images") {
  .imaging_require_capability("foundation-model", "foundation_model")
  receipt <- .imaging_capability_receipt("foundation-model")
  synthetic <- identical(profile$profile, "pai_ct_synthetic_v1")
  if (!identical(synthetic, identical(receipt$variant, "synthetic")))
    stop("Foundation profile does not match the prepared runtime.", call. = FALSE)
  inputs <- .foundation_inputs(authorized, image_asset)
  tab <- inputs$data; records <- inputs$records; ids <- inputs$ids
  worker_manifest <- inputs$manifest; map <- inputs$map
  id <- gsub("-", "", uuid::UUIDgenerate(use.time = FALSE), fixed = TRUE)
  root <- file.path(.imaging_analysis_home(), "foundation", "preparation", id)
  if (.imaging_runner_path_is_symlink(root)) stop("Invalid foundation preparation directory.", call. = FALSE)
  dir.create(root, recursive = TRUE, mode = "0700")
  on.exit(unlink(root, recursive = TRUE, force = TRUE), add = TRUE)
  tokens <- vapply(ids, function(x) gsub("-", "", uuid::UUIDgenerate(use.time = FALSE), fixed = TRUE), character(1))
  cases <- lapply(seq_along(records), function(i) {
    record <- records[[i]]
    path <- record$uri
    if (!identical(authorized$backend$type, "file")) {
      # Only the local preprocessing subprocess receives storage routes.
      extension <- if (grepl("[.]nii[.]gz$", path)) ".nii.gz" else paste0(".", tools::file_ext(path))
      path <- file.path(root, paste0(tokens[[i]], extension))
      backend_get_file(authorized$backend, record$uri, path, overwrite = FALSE,
        version_id = record$version_id %||% NULL)
    }
    list(token = tokens[[i]], image_path = path, size = record$size,
      sha256 = record$content_hash,
      seed_lps = unname(as.numeric(unlist(tab[i, c("coordX", "coordY", "coordZ")]))))
  })
  spec <- file.path(root, "prepare.json")
  jsonlite::write_json(list(profile = profile$profile, cases = cases), spec,
    auto_unbox = TRUE, digits = NA)
  archive_root <- file.path(.imaging_analysis_home(), "foundation", "inputs")
  dir.create(archive_root, recursive = TRUE, showWarnings = FALSE, mode = "0700")
  archive <- file.path(archive_root, paste0(id, ".zip"))
  prepared <- FALSE
  on.exit(if (!prepared) unlink(archive, force = TRUE), add = TRUE)
  result <- processx::run(receipt$python,
    c(system.file("python", "dsimaging_foundation.py", package = "dsImaging"),
      "--prepare", spec, "--output", archive), timeout = 900000L,
    error_on_status = FALSE, env = c(PYTHONDONTWRITEBYTECODE = "1"))
  if (result$status != 0L || !file.exists(archive))
    stop("Site-local foundation preprocessing failed; administrator diagnostics are required.", call. = FALSE)
  Sys.chmod(archive, "0600", use_umask = FALSE)
  worker_context <- .register_imaging_worker_context(authorized, asset_names = image_asset,
    collection_map = map, worker_manifest = worker_manifest)
  prepared <- TRUE
  list(id = id, archive = archive, sample_ids = ids, tokens = tokens,
    worker_context = worker_context, model_manifest_sha256 = if (synthetic)
      "synthetic-no-clinical-model" else receipt$model$manifest_sha256,
    runtime_identity = receipt$runtime_fingerprint,
    input_identity = .imaging_worker_asset_identity(map, worker_manifest, image_asset))
}

#' Submit frozen CT foundation-model inference
#'
#' DataSHIELD ASSIGN method. Uses admitted tumour seed coordinates and CT
#' volumes, performs the exact selected transform locally, and delegates only
#' de-identified 50-cube tensors. Returns an opaque workflow, never feature rows.
#' @param request_encoded Encoded request containing handle, image_asset,
#'   profile and optional alias. Research SimpleITK preprocessing is the server default.
#' @return Server-side workflow handle.
#' @export
imagingProcessFoundationModelDS <- function(request_encoded) {
  .dsimaging_require_literal_arguments()
  owner_env <- parent.frame()
  req <- .imaging_allowed_list(.imaging_request(request_encoded),
    c("handle", "dataset_id", "image_asset", "profile", "alias",
      "expected_effective_settings_fingerprint"), "foundation request")
  context <- .imaging_authorized_request(req, owner_env)
  authorized <- context$authorized
  profile <- .foundation_profile(req$profile %||% "pai_ct_research_sitk_v1")
  image_asset <- .imaging_safe_name(req$image_asset %||% "images", "image_asset")
  alias <- .imaging_safe_name(req$alias, "alias", required = FALSE)
  plan <- .imaging_enforce_plan(req, "foundation_model")
  .register_foundation_model_runners()
  .register_foundation_model_publishers()
  unit <- dsHPC::hpcUnitSelectionInternal(owner_env, default_label = "dsImaging")
  input <- .foundation_prepare(authorized, profile, image_asset)
  runtime_identity <- .imaging_runtime_identity(unit, "foundation-model")
  seal <- .imaging_authorized_collection_seal(authorized)
  derivation <- compute_derivation_hash(dataset_id = authorized$dataset_id,
    collection_seal = seal, profile = profile$preprocessing_sha256,
    input_identity = input$input_identity, runtime_identity = runtime_identity,
    model_manifest_sha256 = input$model_manifest_sha256, execution_unit = unit)
  document <- list(schema_version = 1L, dataset_id = authorized$dataset_id,
    worker_context = input$worker_context, collection_seal = seal,
    profile = profile$profile, preprocessing_sha256 = profile$preprocessing_sha256,
    model_content_sha256 = profile$model_content_sha256,
    model_manifest_sha256 = input$model_manifest_sha256, runtime_identity = runtime_identity,
    standin = identical(profile$profile, "pai_ct_synthetic_v1"),
    sample_ids = as.list(input$sample_ids), tokens = as.list(input$tokens),
    derivation_hash = derivation, alias = alias, archive = input$archive)
  path <- .foundation_context_path(input$id)
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE, mode = "0700")
  jsonlite::write_json(document, path, auto_unbox = TRUE, null = "null", digits = NA)
  Sys.chmod(path, "0600", use_umask = FALSE)
  # dsHPC 0.5.0 persists numeric crop vectors as JSON lists, then its dispatcher
  # requires is.numeric(crop$size/origin). Omit that optional declaration until
  # the SDK round-trip is fixed: the archive contract itself verifies the actual
  # 50-cube crop and carries its dimensions. Minimisation remains explicit.
  artifacts <- list(patches = dsHPC::ds_delegation_input(input$archive, "foundation_patches",
    minimised = TRUE))
  if (!document$standin) {
    model <- .imaging_capability_receipt("foundation-model")$model
    verified <- .model_bundle_command("verify", c("--provider", "fmcib", "--task", "pai-ct-v1"))
    if (!identical(verified$manifest_sha256, document$model_manifest_sha256))
      stop("Foundation model pin changed during preparation.", call. = FALSE)
    artifacts$model_manifest <- dsHPC::ds_input_file(model$manifest_path, "json")
    artifacts$model_registry <- dsHPC::ds_input_file(model$registry_path, "json")
    for (role in c("encoder", "head")) artifacts[[role]] <- dsHPC::ds_input_file(
      file.path(verified$path, verified$manifest$runtime[[role]]), "model_weights")
  }
  job <- dsHPC::ds_job(label = "dsImaging", name = "Frozen CT foundation model",
    visibility = "global", tags = c("foundation_model", profile$profile), steps = list(
      dsHPC::ds_step_run_artifact("foundation_model", params = list(profile = profile$profile),
        artifacts = artifacts),
      dsHPC::ds_step_publish("imaging_foundation", .foundation_outputs(),
        config = list(context_id = input$id, context_sha256 = digest::digest(file = path, algo = "sha256")),
        publisher_package = "dsImaging")))
  workflow <- .imaging_submit_job(job, owner_env, authorized$dataset_id, input$worker_context,
    "embedding_table", derivation, unit_selection = unit, collection_seal = seal)
  .imaging_seal_plan_workflow(workflow, plan, runtime_identity, owner_env)
}

.foundation_read_validated <- function(context, outputs) {
  document <- .foundation_context(context)
  if (!identical(sort(names(outputs)), c("features", "provenance")))
    stop("Foundation output contract is incomplete.", call. = FALSE)
  for (output in outputs) {
    if (.imaging_runner_path_is_symlink(output$path) || !file.exists(output$path) ||
        !identical(digest::digest(file = output$path, algo = "sha256"), output$sha256))
      stop("Foundation output checksum mismatch.", call. = FALSE)
  }
  if (file.info(outputs$provenance$path)$size > 65536 ||
      file.info(outputs$features$path)$size > (length(document$tokens) + 1) * 4099 * 40)
    stop("Foundation output exceeds its admitted roster size limit.", call. = FALSE)
  summary <- jsonlite::fromJSON(outputs$provenance$path, simplifyVector = FALSE)
  fields <- c("profile", "preprocessing_sha256", "model_manifest_sha256", "model_content_sha256", "standin")
  if (!identical(summary$schema_version, 1L) ||
      !all(vapply(fields, function(x) identical(summary[[x]], document[[x]]), logical(1))) ||
      !identical(summary$n_features, 4096L) ||
      !identical(summary$feature_order, "feature_0001..feature_4096") ||
      !identical(summary$risk_definition, "1 - Pr(class 1: survival)") ||
      !isTRUE(all.equal(summary$risk_threshold, 0.460321433153684, tolerance = 0)))
    stop("Foundation scientific provenance mismatch.", call. = FALSE)
  data <- utils::read.csv(outputs$features$path, check.names = FALSE, stringsAsFactors = FALSE,
    colClasses = c(sample_id = "character"))
  expected <- c("sample_id", sprintf("feature_%04d", seq_len(4096)), "risk_score", "risk_group")
  tokens <- as.character(unlist(document$tokens, use.names = FALSE))
  if (!identical(names(data), expected) || nrow(data) != length(tokens) ||
      summary$n_cases != length(tokens) || anyDuplicated(data$sample_id) ||
      !setequal(data$sample_id, tokens) ||
      !all(vapply(data[-1L], is.numeric, logical(1))) ||
      any(!is.finite(as.matrix(data[-1L]))) || any(data$risk_score < 0 | data$risk_score > 1) ||
      !all(data$risk_group == as.integer(data$risk_score > 0.460321433153684)))
    stop("Foundation output must cover every admitted case with finite frozen features and scores.", call. = FALSE)
  data <- data[match(tokens, data$sample_id), , drop = FALSE]
  data$sample_id <- as.character(unlist(document$sample_ids, use.names = FALSE))
  list(document = document, data = data, summary = summary)
}

.foundation_validate <- function(context, outputs) {
  result <- .foundation_read_validated(context, outputs)
  temporary <- tempfile("foundation-validation-")
  dir.create(temporary, mode = "0700")
  on.exit(unlink(temporary, recursive = TRUE, force = TRUE), add = TRUE)
  utils::write.csv(result$data, file.path(temporary, "features.csv"), row.names = FALSE)
  seal <- .assert_publishable_imaging_feature_asset(temporary, "embedding_table",
    list(dataset_id = result$document$worker_context), runner = "foundation_model")
  if (!identical(as.character(seal), result$document$collection_seal))
    stop("Foundation publication admission changed.", call. = FALSE)
  TRUE
}

.foundation_publish <- function(context, outputs) {
  result <- .foundation_read_validated(context, outputs)
  document <- result$document
  key <- context$publication_key
  if (!is.character(key) || length(key) != 1L || !grepl("^[a-f0-9]{64}$", key))
    stop("Foundation publication requires its SDK idempotency key.", call. = FALSE)
  root <- file.path(.imaging_analysis_home(), "foundation", "assets", key)
  if (.imaging_runner_path_is_symlink(root)) stop("Invalid foundation asset directory.", call. = FALSE)
  dir.create(root, recursive = TRUE, showWarnings = FALSE, mode = "0700")
  ledger <- file.path(root, "publication.json")
  hashes <- lapply(outputs, `[[`, "sha256")
  if (file.exists(ledger)) {
    previous <- jsonlite::fromJSON(ledger, simplifyVector = FALSE)
    contents_valid <- is.list(previous$published_hashes) && all(vapply(
      names(previous$published_hashes), function(name) {
        candidate <- file.path(root, name)
        name %in% c("features.csv", "foundation_summary.json") &&
          !.imaging_runner_path_is_symlink(candidate) && file.exists(candidate) &&
          identical(digest::digest(file = candidate, algo = "sha256"), previous$published_hashes[[name]])
      }, logical(1))) && length(previous$published_hashes) == 2L
    db <- .asset_db_connect()
    asset <- tryCatch(.asset_get(db, previous$asset_id), finally = .asset_db_close(db))
    provenance <- if (is.null(asset)) NULL else tryCatch(
      jsonlite::fromJSON(asset$provenance_json, simplifyVector = FALSE), error = function(e) NULL)
    asset_valid <- !is.null(asset) && identical(asset$status, "active") &&
      identical(asset$dataset_id, document$dataset_id) && identical(asset$path_or_root, root) &&
      identical(asset$derivation_hash, document$derivation_hash) &&
      identical(asset$collection_seal, document$collection_seal) &&
      identical(provenance$publication_key, key)
    if (!identical(previous$publication_key, key) || !identical(previous$hashes, hashes) ||
        !contents_valid || !isTRUE(asset_valid))
      stop("Foundation publication replay changed its content.", call. = FALSE)
    .imaging_tracking_publish_job_asset(context$job_id, previous$asset_id)
    return(dsHPC::ds_publication(previous$asset_id, kind = "embedding_table"))
  }
  # This is the first point at which the inverse pseudonym mapping is restored;
  # the resulting table remains in a protected site-local asset directory.
  utils::write.csv(result$data, file.path(root, "features.csv"), row.names = FALSE)
  jsonlite::write_json(result$summary, file.path(root, "foundation_summary.json"), auto_unbox = TRUE, digits = NA)
  asset_id <- register_derived_asset(document$dataset_id, "embedding_table", root,
    derivation_hash = document$derivation_hash, collection_seal = document$collection_seal,
    provenance = list(runner = "foundation_model", profile = document$profile,
      model_manifest_sha256 = document$model_manifest_sha256,
      model_content_sha256 = document$model_content_sha256,
      preprocessing_sha256 = document$preprocessing_sha256,
      runtime_identity = document$runtime_identity, standin = document$standin,
      publication_key = key, job_id = context$job_id, risk_definition = result$summary$risk_definition),
    created_by_job = context$job_id, visibility = "global", alias = document$alias)
  published_hashes <- lapply(stats::setNames(c("features.csv", "foundation_summary.json"),
    c("features.csv", "foundation_summary.json")), function(name)
      digest::digest(file = file.path(root, name), algo = "sha256"))
  temporary <- tempfile(".publication-", tmpdir = root)
  on.exit(unlink(temporary, force = TRUE), add = TRUE)
  jsonlite::write_json(list(publication_key = key, asset_id = asset_id, hashes = hashes,
    published_hashes = published_hashes), temporary, auto_unbox = TRUE)
  Sys.chmod(temporary, "0600", use_umask = FALSE)
  if (!file.rename(temporary, ledger)) stop("Cannot persist foundation publication receipt.", call. = FALSE)
  .imaging_tracking_publish_job_asset(context$job_id, asset_id)
  dsHPC::ds_publication(asset_id, kind = "embedding_table")
}
