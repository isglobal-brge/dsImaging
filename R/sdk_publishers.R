# Typed publication is a two-phase domain contract. Validation has no catalogue
# side effects. The commit records the SDK publication key in the same SQLite
# transaction as the asset, so restarted callbacks return the original asset.
.imaging_sdk_publication_hash <- function(outputs) {
  digest::digest(c(outputs$inventory$sha256, outputs$payload$sha256), algo = "sha256")
}

# Read only the bounded regular-file subset of USTAR emitted by the installed
# bridge. No system tar extraction, links, device nodes, PAX path overrides,
# absolute paths or parent traversal are accepted from a remote worker.
.imaging_unpack_payload <- function(path, target, records) {
  stream <- file(path, "rb")
  on.exit(close(stream), add = TRUE)
  text_field <- function(bytes) {
    zero <- which(bytes == as.raw(0))
    if (length(zero)) bytes <- utils::head(bytes, zero[[1L]] - 1L)
    rawToChar(bytes)
  }
  octal <- function(bytes) {
    value <- trimws(text_field(bytes))
    if (!grepl("^[0-7]+$", value)) stop("Invalid imaging archive number.", call. = FALSE)
    digits <- as.numeric(strsplit(value, "", fixed = TRUE)[[1L]])
    sum(digits * 8^rev(seq_along(digits) - 1L))
  }
  expected <- stats::setNames(records, vapply(records, `[[`, character(1), "file"))
  seen <- character()
  repeat {
    header <- readBin(stream, "raw", n = 512L)
    if (length(header) != 512L) stop("Incomplete imaging archive.", call. = FALSE)
    if (all(header == as.raw(0))) break
    checksum <- octal(header[149:156])
    checked <- header; checked[149:156] <- as.raw(32)
    if (sum(as.numeric(checked)) != checksum)
      stop("Imaging archive checksum is invalid.", call. = FALSE)
    name <- text_field(header[1:100]); prefix <- text_field(header[346:500])
    if (nzchar(prefix)) name <- paste(prefix, name, sep = "/")
    kind <- text_field(header[157L])
    size <- octal(header[125:136])
    if (!kind %in% c("", "0") || !name %in% names(expected) || name %in% seen ||
        !identical(size, as.numeric(expected[[name]]$size)))
      stop("Imaging archive contains an undeclared file or unsafe entry.", call. = FALSE)
    dest <- file.path(target, name)
    dir.create(dirname(dest), recursive = TRUE, showWarnings = FALSE, mode = "0700")
    handle <- file(dest, "wb")
    tryCatch({
      left <- size
      while (left > 0) {
        amount <- as.integer(min(left, 1024^2))
        block <- readBin(stream, "raw", n = amount)
        if (length(block) != amount) stop("Incomplete imaging archive.", call. = FALSE)
        writeBin(block, handle)
        left <- left - amount
      }
    }, finally = close(handle))
    Sys.chmod(dest, "0600")
    padding <- (512 - size %% 512) %% 512
    if (length(readBin(stream, "raw", n = as.integer(padding))) != padding)
      stop("Incomplete imaging archive.", call. = FALSE)
    seen <- c(seen, name)
  }
  if (!setequal(seen, names(expected))) stop("Imaging archive has incomplete membership.", call. = FALSE)
  invisible(TRUE)
}

.imaging_inventory_root <- function(context, outputs) {
  item <- outputs$inventory
  payload <- outputs$payload
  if (!is.list(item) || !identical(item$kind, "json") ||
      !identical(item$schema, "dsimaging_inventory_v1") || !is.list(payload) ||
      !identical(payload$kind, "imaging_archive") || !identical(payload$schema, "dsimaging_payload_v1"))
    stop("Imaging output inventory contract is invalid.", call. = FALSE)
  dsHPC::ds_input_file(item$path, "json", item$sha256)
  dsHPC::ds_input_file(payload$path, "imaging_archive", payload$sha256)
  if (file.info(item$path)$size > 16 * 1024^2)
    stop("Imaging output inventory is too large.", call. = FALSE)
  inventory <- jsonlite::fromJSON(item$path, simplifyVector = FALSE)
  step <- context$metadata$domain_step
  module <- .imaging_runner_definitions()[[step$runner %||% "pyradiomics_extract"]]$module
  if (!identical(as.integer(inventory$schema_version), 1L) ||
      !identical(inventory$module, module) || !is.list(inventory$files) ||
      !length(inventory$files) || length(inventory$files) > 100000L)
    stop("Imaging output provenance is invalid.", call. = FALSE)
  names <- character()
  for (record in inventory$files) {
    relative <- record$file
    if (!is.character(relative) || length(relative) != 1L || is.na(relative) ||
        !nzchar(relative) || grepl("(^[/\\\\])|(^|[/\\\\])[.][.]?([/\\\\]|$)|[\r\n:]", relative) ||
        relative %in% names || relative %in% c("dsimaging_inventory.json", "dsimaging_payload.tar") ||
        !is.numeric(record$size) || length(record$size) != 1L || is.na(record$size) ||
        !is.finite(record$size) || record$size < 0 || record$size %% 1 != 0 ||
        !is.character(record$sha256) || length(record$sha256) != 1L ||
        !grepl("^[0-9a-f]{64}$", record$sha256))
      stop("Imaging output inventory is not confined.", call. = FALSE)
    names <- c(names, relative)
  }
  cache <- file.path(.imaging_analysis_home(), "sdk-publications")
  dir.create(cache, recursive = TRUE, showWarnings = FALSE, mode = "0700")
  root <- file.path(cache, .imaging_sdk_publication_hash(outputs))
  if (.imaging_runner_path_is_symlink(root) || .imaging_runner_path_is_symlink(cache))
    stop("Imaging publication storage is unavailable.", call. = FALSE)
  if (!dir.exists(root)) {
    pending <- tempfile(".unpack-", tmpdir = cache)
    dir.create(pending, mode = "0700")
    on.exit(unlink(pending, recursive = TRUE), add = TRUE)
    .imaging_unpack_payload(payload$path, pending, inventory$files)
    if (!dir.exists(root) && !file.rename(pending, root))
      stop("Imaging publication storage is unavailable.", call. = FALSE)
  }
  for (record in inventory$files) {
    path <- file.path(root, record$file)
    dsHPC::ds_input_file(path, "file", record$sha256)
    if (!identical(as.numeric(file.info(path)$size), as.numeric(record$size)))
      stop("Imaging output size does not match its inventory.", call. = FALSE)
  }
  actual <- list.files(root, recursive = TRUE, all.files = TRUE, no.. = TRUE)
  actual <- actual[!file.info(file.path(root, actual))$isdir]
  if (!setequal(actual, names)) stop("Imaging output contains unregistered artifacts.", call. = FALSE)
  root
}

.imaging_v2_validate <- function(context, outputs) {
  if (!identical(as.integer(context$schema_version), 2L) ||
      !identical(context$provider, "dsImaging") ||
      !grepl("^[0-9a-f]{64}$", context$publication_key %||% ""))
    stop("Imaging publication context is invalid.", call. = FALSE)
  root <- .imaging_inventory_root(context, outputs)
  step <- context$metadata$domain_step
  config <- step$config %||% list()
  if (identical(step$publish_kind, "imaging_radiomics_image_result")) {
    gen <- get_generation(config$generation_id)
    if (is.null(gen) || !identical(as.character(gen$dataset_id), config$dataset_id))
      stop("Radiomics publication generation is unavailable.", call. = FALSE)
    spec <- jsonlite::fromJSON(gen$spec_json, simplifyVector = FALSE)
    .imaging_generation_runtime_identity(spec)
    resolved <- .resolve_ds_from_generation(config$generation_id, config$dataset_id)
    manifest <- resolved$manifest %||% parse_manifest(resolved$manifest_uri, resolved$backend)
    admission <- .imaging_privacy_admission(manifest, resolved$backend)
    if (!config$sample_id %in% admission$roster$sample_ids ||
        !identical(.imaging_authorized_collection_seal(resolved), gen$collection_seal))
      stop("Radiomics publication sample is not admitted.", call. = FALSE)
    if (identical(gen$kind, "voxel_map_root")) {
      .verify_radiomics_snapshot(spec$profile_snapshot)
      doc <- .imaging_voxel_manifest(root, spec$profile_signature, config$sample_id)
      selected <- .generation_selected_features(gen)
      if (length(selected) && !setequal(selected, names(doc$samples[[1L]]$maps)))
        stop("Voxel feature selection changed.", call. = FALSE)
      source <- resolved$collection_snapshot$records %||%
        resolved$handle$collection_snapshot$records
      record <- Filter(function(x) identical(x$sample_id, config$sample_id), source)
      if (length(record) != 1L ||
          !identical(doc$samples[[1L]]$source_sha256, record[[1L]]$content_hash) ||
          (!is.null(spec$mask_hashes[[config$sample_id]]) &&
           !identical(doc$samples[[1L]]$mask_sha256, spec$mask_hashes[[config$sample_id]])))
        stop("Voxel source lineage changed.", call. = FALSE)
      return(TRUE)
    }
    tables <- list.files(root, pattern = "[.](csv|parquet)$", full.names = TRUE)
    if (length(tables) != 1L) stop("Radiomics publication table is unavailable.", call. = FALSE)
    table <- if (endsWith(tables, ".parquet")) as.data.frame(.imaging_read_parquet(tables)) else
      utils::read.csv(tables, stringsAsFactors = FALSE)
    required <- c("sample_id", .generation_selected_features(gen))
    if (nrow(table) != 1L || !all(required %in% names(table)) ||
        !identical(as.character(table$sample_id), config$sample_id) ||
        any(vapply(table[setdiff(names(table), "sample_id")],
          function(x) !is.numeric(x) || any(!is.finite(x)), logical(1))))
      stop("Radiomics publication does not match its admitted sample and profile.", call. = FALSE)
    summary <- jsonlite::fromJSON(file.path(root, "extraction_summary.json"))
    if (!identical(summary$effective_settings_hash, spec$profile_snapshot$settings_sha256))
      stop("Radiomics publication profile changed.", call. = FALSE)
  } else {
    .assert_publishable_imaging_feature_asset(root, step$asset_type, config, step$runner)
    if (identical(step$publish_kind, "imaging_radiomics_asset")) {
      .verify_radiomics_snapshot(config)
      summary <- jsonlite::fromJSON(file.path(root, "extraction_summary.json"))
      if (!identical(summary$effective_settings_hash, config$settings_sha256) ||
          !grepl("^[0-9a-f]{64}$", step$runtime_identity %||% ""))
        stop("Radiomics output does not match its profile and runtime provenance.", call. = FALSE)
    }
  }
  TRUE
}

.imaging_v2_commit <- function(context, outputs) {
  root <- .imaging_inventory_root(context, outputs)
  step <- context$metadata$domain_step
  cfg <- step$config %||% list()
  db <- .asset_db_connect()
  on.exit(.asset_db_close(db), add = TRUE)
  DBI::dbExecute(db, "CREATE TABLE IF NOT EXISTS sdk_publications
    (publication_key TEXT PRIMARY KEY, reference TEXT NOT NULL, output_hash TEXT NOT NULL)")
  previous <- DBI::dbGetQuery(db, "SELECT reference, output_hash FROM sdk_publications WHERE publication_key = ?",
    params = list(context$publication_key))
  per_image <- identical(step$publish_kind, "imaging_radiomics_image_result")
  if (nrow(previous)) {
    if (!identical(previous$output_hash[[1L]], .imaging_sdk_publication_hash(outputs)))
      stop("An imaging publication key was reused for changed output.", call. = FALSE)
    # A worker may restart after the asset transaction and before its tracking
    # alias is registered. Repeat the idempotent alias step on that path too.
    if (!per_image && isTRUE(step$tracking_output))
      .imaging_tracking_publish_job_asset(context$job_id, previous$reference[[1L]])
    return(dsHPC::ds_publication(previous$reference[[1L]],
      if (per_image) "imaging_generation" else "domain_reference"))
  }
  if (per_image) {
    gen <- get_generation(cfg$generation_id)
    table <- if (identical(gen$kind, "voxel_map_root"))
      file.path(root, "dsimaging_output_manifest.json") else
      list.files(root, pattern = "[.](csv|parquet)$", full.names = TRUE)
    complete_item_atomic(cfg$generation_id, cfg$sample_id, "completed", artifact_relpath = table[[1L]])
    # All children share one opaque generation reference; no per-case asset is
    # made reusable through the logical tracking root.
    reference <- cfg$generation_id
    DBI::dbExecute(db, "INSERT OR IGNORE INTO sdk_publications VALUES (?, ?, ?)",
      params = list(context$publication_key, reference, .imaging_sdk_publication_hash(outputs)))
    tryCatch(.drip_feed_next_batch(cfg$generation_id, cfg$dataset_id), error = function(e) NULL)
    return(dsHPC::ds_publication(reference, "imaging_generation"))
  }
  seal <- .assert_publishable_imaging_feature_asset(root, step$asset_type, cfg, step$runner)
  provenance <- list(type = "dshpc_sdk_v2", job_id = context$job_id,
    publication_key = context$publication_key, runner = step$runner, config = cfg,
    runtime_identity = step$runtime_identity, runtime_provenance = context$provenance,
    effective_settings_hash = cfg$settings_sha256, output = .imaging_output_metadata(root))
  DBI::dbExecute(db, "BEGIN IMMEDIATE")
  committed <- FALSE
  on.exit(if (!committed) try(DBI::dbExecute(db, "ROLLBACK"), silent = TRUE), add = TRUE)
  previous <- DBI::dbGetQuery(db, "SELECT reference, output_hash FROM sdk_publications WHERE publication_key = ?",
    params = list(context$publication_key))
  if (nrow(previous)) {
    if (!identical(previous$output_hash[[1L]], .imaging_sdk_publication_hash(outputs)))
      stop("An imaging publication key was reused for changed output.", call. = FALSE)
    reference <- previous$reference[[1L]]
  } else {
    reference <- .asset_register(db, dataset_id = step$dataset_id, kind = step$asset_type,
      path_or_root = root, derivation_hash = step$derivation_hash,
      provenance = provenance, created_by = context$metadata$owner_id,
      created_by_job = context$job_id, collection_seal = seal,
      visibility = context$metadata$visibility, .in_transaction = TRUE)
    if (!is.null(step$alias) && identical(context$metadata$visibility, "global"))
      .asset_set_alias(db, step$dataset_id, step$alias, reference)
    DBI::dbExecute(db, "INSERT INTO sdk_publications VALUES (?, ?, ?)",
      params = list(context$publication_key, reference, .imaging_sdk_publication_hash(outputs)))
  }
  DBI::dbExecute(db, "COMMIT")
  committed <- TRUE
  # Compatibility alias for the unchanged 0.7.0 dsImaging analyst API. dsHPC
  # also registers its neutral publication alias from the typed return value.
  if (isTRUE(step$tracking_output)) .imaging_tracking_publish_job_asset(context$job_id, reference)
  dsHPC::ds_publication(reference)
}
