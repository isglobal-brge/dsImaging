# Released relational collections. This is a server-side adapter: the original
# contract, file locators, patient relations and provenance never leave the site.
.is_collection_manifest <- function(x) {
  inherits(x, "dsimaging_collection_manifest_v1") &&
    identical(x$.collection$contract, "dsimaging-collection")
}

.collection_id <- function(x, lower = FALSE) {
  .snapshot_scalar(x, 128L) && grepl(if (lower)
    "^[a-z0-9][a-z0-9._-]*$" else "^[A-Za-z0-9][A-Za-z0-9._-]*$", x) &&
    !x %in% c(".", "..")
}

.collection_hash <- function(x) .snapshot_scalar(x, 64L) && grepl("^[a-f0-9]{64}$", x)
.collection_size <- function(x) is.numeric(x) && length(x) == 1L &&
  !is.na(x) && is.finite(x) && x >= 0 && x <= 2^53 && x %% 1 == 0

.collection_location <- function(uri) {
  if (!.snapshot_scalar(uri) || !grepl(
      "/collections/[a-z0-9][a-z0-9._-]*/revisions/[A-Za-z0-9][A-Za-z0-9._-]*/collection[.]json$", uri) ||
      grepl("[\\\\?#]", uri) ||
      any(strsplit(uri, "/", fixed = TRUE)[[1L]] %in% c(".", ".."))) .snapshot_fail()
  root <- dirname(uri)
  collection_root <- dirname(dirname(root))
  list(root = root, collection_root = collection_root,
    revision = basename(root), collection_id = basename(collection_root))
}

.collection_read_json <- function(uri, backend, max_bytes = 128 * 1024^2) {
  info <- backend_head(backend, uri)
  if (is.null(info) || !.collection_size(info$size) || info$size > max_bytes) .snapshot_fail()
  tmp <- tempfile(fileext = ".json")
  on.exit(unlink(tmp), add = TRUE)
  backend_get_file(backend, uri, tmp, overwrite = TRUE)
  if (file.info(tmp)$size != info$size) .snapshot_fail()
  value <- tryCatch(jsonlite::fromJSON(tmp, simplifyVector = FALSE),
    error = function(e) .snapshot_fail())
  if (!is.list(value)) .snapshot_fail()
  list(value = value, sha256 = digest::digest(file = tmp, algo = "sha256"))
}

.collection_release_receipt <- function(uri, backend) {
  location <- .collection_location(uri)
  # A failed authorization/transport check is not a negative revocation check.
  revoked <- paste0(location$collection_root, "/revoked/", location$revision, ".json")
  if (!is.null(backend_head(backend, revoked))) .snapshot_fail()
  receipt_uri <- paste0(location$collection_root, "/releases/", location$revision, ".json")
  receipt <- .collection_read_json(receipt_uri, backend, 65536)$value
  if (!identical(receipt$revision, location$revision) ||
      !.collection_hash(receipt$manifest_sha256)) .snapshot_fail()
  receipt
}

.read_collection_contract <- function(uri, backend) {
  location <- .collection_location(uri)
  if (identical(backend$type, "file")) {
    .snapshot_no_symlinks(uri, location$collection_root)
    allowed <- getOption("dsimaging.allowed_roots", NULL)
    if (!is.null(allowed) && !any(vapply(allowed, function(root) {
      path <- normalizePath(uri, mustWork = TRUE)
      startsWith(path, paste0(sub("/+$", "", normalizePath(root, mustWork = TRUE)), "/"))
    }, logical(1)))) .snapshot_fail()
  }
  receipt <- .collection_release_receipt(uri, backend)
  document <- .collection_read_json(uri, backend)
  if (!identical(receipt$manifest_sha256, document$sha256)) .snapshot_fail()
  expected <- backend$config$manifest_sha256 %||% NULL
  if (!is.null(expected) && !identical(expected, document$sha256)) .snapshot_fail()
  value <- document$value
  if (!identical(value$contract, "dsimaging-collection") ||
      !.snapshot_scalar(value$contract_version, 32L) ||
      !grepl("^1[.][0-9]+$", value$contract_version))
    stop("Unsupported imaging collection contract version.", call. = FALSE)
  if (!identical(value$collection_id, location$collection_id) ||
      !identical(value$revision, location$revision) ||
      !identical(value$collection_uri, uri)) .snapshot_fail()
  .validate_collection_relations(value, backend, location)
  .collection_manifest(value, document$sha256, uri)
}

.validate_collection_relations <- function(value, backend, location) {
  for (field in c("project", "title", "created_at"))
    if (!.snapshot_scalar(value[[field]])) .snapshot_fail()
  for (field in c("source", "conversion", "metadata", "cases", "series", "assets"))
    if (!is.list(value[[field]])) .snapshot_fail()
  if (!is.null(value$parent_revision) && !.collection_id(value$parent_revision)) .snapshot_fail()
  ids <- function(rows, field) {
    result <- vapply(rows, function(row) {
      if (!is.list(row) || !.collection_id(row[[field]])) .snapshot_fail()
      row[[field]]
    }, character(1))
    if (anyDuplicated(result)) .snapshot_fail()
    result
  }
  cases <- ids(value$cases, "case_id")
  series <- ids(value$series, "series_id")
  assets <- ids(value$assets, "asset_id")
  patient <- function(row) {
    x <- row$patient_id
    if (!.snapshot_scalar(x) || !identical(x, .canonical_imaging_privacy_ids(x)) ||
        tolower(x) %in% c("na", "nan", "null", "<na>", "nat")) .snapshot_fail()
    x
  }
  case_patient <- stats::setNames(vapply(value$cases, patient, character(1)), cases)
  series_case <- stats::setNames(vapply(value$series, function(row) {
    if (!.collection_id(row$case_id) || !row$case_id %in% cases ||
        !identical(patient(row), unname(case_patient[row$case_id])) ||
        !is.list(row$geometry) || !is.list(row$provenance)) .snapshot_fail()
    row$case_id
  }, character(1)), series)
  seen_files <- character()
  for (asset in value$assets) {
    if (!.collection_id(asset$case_id) || !asset$case_id %in% cases ||
        !.collection_id(asset$series_id) || !asset$series_id %in% series ||
        !identical(asset$case_id, unname(series_case[asset$series_id])) ||
        !identical(patient(asset), unname(case_patient[asset$case_id])) ||
        !.snapshot_scalar(asset$kind, 128L) || !.snapshot_scalar(asset$role, 128L) ||
        !asset$source_kind %in% c("single_file", "dicom_series", "file_bundle") ||
        !is.list(asset$files) || !length(asset$files) ||
        !.collection_hash(asset$sha256) || !.collection_size(asset$size)) .snapshot_fail()
    for (field in c("geometry", "provenance", "conversion", "derived_from"))
      if (!is.list(asset[[field]])) .snapshot_fail()
    parents <- unlist(asset$derived_from, use.names = FALSE)
    if (length(parents) && (!is.character(parents) || any(!parents %in% assets) ||
        anyDuplicated(parents) || asset$asset_id %in% parents)) .snapshot_fail()
    .snapshot_relative_object(asset$uri, location$root, backend$type)
    paths <- vapply(asset$files, function(file) {
      if (!is.list(file) || !.collection_hash(file$sha256) || !.collection_size(file$size)) .snapshot_fail()
      path <- .snapshot_safe_relative_path(file$relative_path)
      if (!identical(.snapshot_relative_object(file$uri, location$root, backend$type),
          paste0("data/", asset$asset_id, "/", path))) .snapshot_fail()
      if (!is.null(file$version_id) && (!identical(backend$type, "s3") ||
          !.snapshot_scalar(file$version_id, 1024L))) .snapshot_fail()
      path
    }, character(1))
    if (anyDuplicated(paths) || asset$size != sum(vapply(asset$files, `[[`, numeric(1), "size"))) .snapshot_fail()
    if (identical(asset$source_kind, "single_file")) {
      if (length(paths) != 1L || !identical(asset$uri, asset$files[[1L]]$uri) ||
          !identical(asset$sha256, asset$files[[1L]]$sha256)) .snapshot_fail()
    } else {
      if (!identical(asset$uri, paste0(location$root, "/data/", asset$asset_id))) .snapshot_fail()
      triples <- lapply(asset$files, function(file) file[c("relative_path", "sha256", "size")])
      canonical <- jsonlite::toJSON(triples, auto_unbox = TRUE, digits = NA)
      if (!identical(asset$sha256, digest::digest(enc2utf8(as.character(canonical)),
          algo = "sha256", serialize = FALSE))) .snapshot_fail()
    }
    seen_files <- c(seen_files, vapply(asset$files, `[[`, character(1), "uri"))
    # Early 1.0 releases also use derived_from for reviewed RT/SEG source
    # references. Those annotations are not computed derived generations.
    generated <- !is.null(asset$derived_inputs) || !is.null(asset$generation_id) ||
      identical(asset$role, "derived")
    if (length(parents) && generated) {
      pins <- asset$derived_inputs
      if (!is.list(pins) || length(pins) != length(parents) ||
          !.snapshot_scalar(asset$generation_id, 66L) ||
          !grepl("^g-[a-f0-9]{64}$", asset$generation_id) ||
          !asset$lineage_status %in% c("current", "stale")) .snapshot_fail()
      pinned <- vapply(pins, function(pin) {
        if (!.collection_id(pin$asset_id) || !.collection_id(pin$revision) ||
            !.collection_hash(pin$sha256) || !.collection_hash(pin$geometry_sha256) ||
            !is.list(pin$files) || !length(pin$files)) .snapshot_fail()
        pin$asset_id
      }, character(1))
      if (anyDuplicated(pinned) || !setequal(parents, pinned)) .snapshot_fail()
    }
  }
  if (anyDuplicated(seen_files)) .snapshot_fail()
  # Topological traversal rejects cycles, including cycles outside image roots.
  pending <- stats::setNames(lapply(value$assets, function(a) unlist(a$derived_from)), assets)
  while (length(pending)) {
    ready <- names(pending)[lengths(pending) == 0L]
    if (!length(ready)) .snapshot_fail()
    pending <- lapply(pending[setdiff(names(pending), ready)], setdiff, y = ready)
  }
  invisible(TRUE)
}

.collection_group <- function(asset) {
  kind <- tolower(asset$kind)
  if (asset$role == "image" && !length(asset$derived_from)) return("images")
  switch(kind, mask = "masks", rtstruct = "rt_structures", rt_struct = "rt_structures",
    seg = "segments", rtseg = "segments", `dicom-seg` = "segments", rtdose = "doses", rtplan = "plans",
    embedding = "embeddings", embedding_table = "embeddings", prediction = "predictions",
    feature_table = "features", features = "features", qc_table = "qc",
    wsi = "slides", `dicom-wsi` = "slides", paste0("kind_", gsub("[^a-z0-9_]", "_", kind)))
}

.collection_manifest <- function(value, sha256, uri) {
  sources <- Filter(function(a) identical(.collection_group(a), "images"), value$assets)
  # Cases without an image still contribute their patient to the full cohort.
  extra <- Filter(function(case) !case$patient_id %in%
    vapply(sources, `[[`, character(1), "patient_id"), value$cases)
  rows <- lapply(sources, function(a) list(sample_id = a$asset_id, patient_id = a$patient_id,
    case_id = a$case_id, series_id = a$series_id, source_kind = a$source_kind, n_files = length(a$files)))
  rows <- c(rows, lapply(extra, function(a) list(sample_id = paste0("case:", a$case_id),
    patient_id = a$patient_id, case_id = a$case_id, series_id = "", source_kind = "none", n_files = 0L)))
  metadata <- if (length(rows)) do.call(rbind, lapply(rows, as.data.frame,
    stringsAsFactors = FALSE)) else data.frame(sample_id = character(), patient_id = character())
  rownames(metadata) <- NULL
  additions <- value$metadata$samples %||% list()
  for (column in setdiff(unique(unlist(lapply(additions, names))), names(metadata))) {
    values <- lapply(metadata$sample_id, function(id) additions[[id]][[column]] %||% NA)
    if (all(vapply(values, function(x) is.atomic(x) && length(x) == 1L, logical(1))))
      metadata[[column]] <- unlist(values, use.names = FALSE)
  }
  groups <- split(value$assets, vapply(value$assets, .collection_group, character(1)))
  kinds <- c(images = "image_root", masks = "mask_root", rt_structures = "rt_struct_root",
    segments = "rt_seg_root", slides = "wsi_root", features = "feature_table",
    embeddings = "embedding_table", qc = "qc_table", doses = "rt_dose_file", plans = "rt_plan_file")
  assets <- lapply(names(groups), function(name) list(kind = unname(kinds[name]) %||% "collection_assets",
    uri = paste0(dirname(uri), "/data"), collection_group = name))
  names(assets) <- names(groups)
  for (name in names(assets)) if (is.na(assets[[name]]$kind)) assets[[name]]$kind <- "collection_assets"
  structure(list(schema_version = 1L, dataset_id = value$revision, title = value$title,
    metadata = list(uri = uri, format = "collection", id_col = "sample_id",
      privacy_unit = "patient", privacy_unit_col = "patient_id",
      privacy_unit_canonicalization = "trim-utf8-v2",
      label_col = value$metadata$label_col, label_levels = value$metadata$label_levels),
    assets = assets, .collection = value, .collection_sha256 = sha256,
    .collection_metadata = metadata), class = "dsimaging_collection_manifest_v1")
}

.collection_snapshot <- function(manifest, backend, admission) {
  value <- manifest$.collection
  root <- paste0(dirname(value$collection_uri), "/data")
  by_id <- stats::setNames(value$assets, vapply(value$assets, `[[`, character(1), "asset_id"))
  lineage <- new.env(parent = emptyenv())
  related <- function(id) {
    if (exists(id, envir = lineage, inherits = FALSE)) return(lineage[[id]])
    asset <- by_id[[id]]
    parents <- lapply(asset$derived_from, related)
    current <- !identical(asset$lineage_status, "stale") &&
      all(vapply(parents, `[[`, logical(1), "current"))
    for (pin in asset$derived_inputs %||% list()) {
      parent <- by_id[[pin$asset_id]]
      current <- current && identical(pin$sha256, parent$sha256) &&
        identical(pin$generation_id, parent$generation_id)
    }
    lineage[[id]] <- list(current = current, patients = unique(c(asset$patient_id,
      unlist(lapply(parents, `[[`, "patients"), use.names = FALSE))))
    lineage[[id]]
  }
  records <- lapply(value$assets, function(asset) {
    files <- lapply(asset$files, function(file) list(
      path = paste0(asset$asset_id, "/", file$relative_path), uri = file$uri,
      role = if (asset$source_kind == "dicom_series") "slice" else "primary",
      content_hash = file$sha256, size = file$size, version_id = file$version_id))
    ancestry <- related(asset$asset_id)
    list(sample_id = asset$asset_id, asset_id = asset$asset_id,
      privacy_id = asset$patient_id, privacy_ids = ancestry$patients,
      case_id = asset$case_id, series_id = asset$series_id, kind = asset$kind, role = asset$role,
      source_kind = asset$source_kind, uri = asset$uri,
      relative_path = .snapshot_relative_object(asset$uri, root, backend$type),
      content_hash = asset$sha256, size = asset$size,
      version_id = if (asset$source_kind == "single_file") asset$files[[1L]]$version_id else NULL,
      n_files = length(files), files = files, geometry = asset$geometry, provenance = asset$provenance,
      conversion = asset$conversion, derived_from = asset$derived_from,
      derived_inputs = asset$derived_inputs, generation_id = asset$generation_id,
      lineage_status = if (ancestry$current) "current" else "stale")
  })
  groups <- split(records, vapply(value$assets, .collection_group, character(1)))
  list(version = 1L, seal = digest::digest(list(manifest$.collection_sha256, admission$roster),
      algo = "sha256"), manifest_hash = manifest$.collection_sha256,
    artifacts = list(collection = list(uri = value$collection_uri, format = "json",
      sha256 = manifest$.collection_sha256)), records = groups$images %||% list(),
    records_by_asset = groups, relations = value)
}

#' Materialize an admitted source reference inside a trusted server package
#'
#' Every file is checked against its exact size and SHA-256, with its S3 version
#' when supplied. Bundle paths and companions are preserved. Revalidation before
#' and after reading rejects a revoked or changed release. No bytes are returned
#' through DataSHIELD; this function is not an assign or aggregate method.
#' @param reference_symbol An opaque imaging reference in the session.
#' @param owner_env DataSHIELD session environment.
#' @param destination A new private server-side directory.
#' @return Invisibly, the admitted records with local file paths.
#' @export
imagingMaterializeReference <- function(reference_symbol, owner_env, destination) {
  .imaging_require_server_consumer()
  .materialize_collection_reference(reference_symbol, owner_env, destination)
}

.materialize_collection_reference <- function(reference_symbol, owner_env, destination) {
  reference <- .resolve_imaging_reference(reference_symbol, owner_env)
  if (file.exists(destination) || !length(reference$records)) .snapshot_fail()
  dir.create(destination, recursive = TRUE, mode = "0700")
  on.exit(unlink(destination, recursive = TRUE), add = TRUE)
  records <- reference$records
  for (i in seq_along(records)) {
    record <- records[[i]]
    if (identical(record$lineage_status, "stale")) .snapshot_fail()
    for (j in seq_along(record$files)) {
      file <- record$files[[j]]
      target <- file.path(destination, .snapshot_safe_relative_path(file$path))
      dir.create(dirname(target), recursive = TRUE, showWarnings = FALSE, mode = "0700")
      uri <- file$uri %||% if (record$source_kind == "single_file") record$uri else
        paste0(record$uri, "/", substring(file$path, nchar(record$relative_path) + 2L))
      backend_get_file(reference$backend, uri, target, version_id = file$version_id %||% record$version_id)
      hash <- file$content_hash %||% record$content_hash
      size <- file$size %||% record$size
      if (file.info(target)$size != size ||
          !identical(digest::digest(file = target, algo = "sha256"), hash)) .snapshot_fail()
      Sys.chmod(target, "0600")
      records[[i]]$files[[j]]$local_path <- target
    }
  }
  after <- .resolve_imaging_reference(reference_symbol, owner_env)
  if (!identical(reference$identity, after$identity)) .snapshot_fail()
  on.exit(NULL)
  invisible(records)
}

# Durable workers receive verified local copies, never the Resource or its
# credentials. The Resource remains in the authorizing R session only.
.stage_collection_worker <- function(authorized, context_id, manifest, mapping) {
  root <- file.path(.imaging_worker_context_dir(), paste0(context_id, ".inputs"))
  if (file.exists(root) || !is.list(mapping)) .snapshot_fail()
  dir.create(root, recursive = TRUE, mode = "0700")
  on.exit(unlink(root, recursive = TRUE), add = TRUE)
  for (name in names(mapping$records_by_asset)) {
    records <- mapping$records_by_asset[[name]]
    asset_root <- file.path(root, name)
    for (i in seq_along(records)) {
      record <- records[[i]]
      files <- if (record$source_kind %in% c("single_file", "mask_file")) list(list(
        path = record$relative_path, uri = record$uri, content_hash = record$content_hash,
        size = record$size, version_id = record$version_id)) else record$files
      for (j in seq_along(files)) {
        f <- files[[j]]
        uri <- f$uri %||% paste0(sub("/+$", "", manifest$assets[[name]]$uri), "/", f$path)
        target <- file.path(asset_root, .snapshot_safe_relative_path(f$path))
        dir.create(dirname(target), recursive = TRUE, showWarnings = FALSE, mode = "0700")
        backend_get_file(authorized$backend, uri, target, version_id = f$version_id)
        if (file.info(target)$size != f$size ||
            !identical(digest::digest(file = target, algo = "sha256"), f$content_hash)) .snapshot_fail()
        Sys.chmod(target, "0600")
        f$uri <- NULL
        f$version_id <- NULL
        files[[j]] <- f
      }
      record$uri <- file.path(asset_root, record$relative_path)
      record$version_id <- NULL
      if (!record$source_kind %in% c("single_file", "mask_file")) record$files <- files
      records[[i]] <- record
    }
    mapping$records_by_asset[[name]] <- records
    manifest$assets[[name]]$uri <- asset_root
  }
  mapping$records <- mapping$records_by_asset[[names(mapping$records_by_asset)[[1L]]]]
  metadata <- file.path(root, "samples.csv")
  utils::write.csv(authorized$manifest$.collection_metadata, metadata, row.names = FALSE)
  Sys.chmod(metadata, "0600")
  manifest$metadata$uri <- metadata
  manifest$metadata$format <- "csv"
  manifest$.collection <- manifest$.collection_sha256 <- manifest$.collection_metadata <- NULL
  # Revalidate the release after staging, including its revocation state.
  current <- parse_manifest(authorized$handle$manifest_uri, authorized$backend)
  if (!identical(current$.collection_sha256, authorized$manifest$.collection_sha256)) .snapshot_fail()
  on.exit(NULL)
  list(root = root, manifest = manifest, collection_map = mapping)
}

.collection_load_table <- function(authorized, group) {
  manifest <- authorized$manifest
  assets <- Filter(function(a) identical(.collection_group(a), group), manifest$.collection$assets)
  if (!length(assets) || !all(vapply(assets, function(a) a$kind %in%
      c('feature_table','features','qc_table','embedding_table','prediction','dose_table'), logical(1))))
    stop('Requested imaging asset is not a loadable feature table.', call. = FALSE)
  records <- .imaging_reference_asset(authorized, group)$records
  roster <- authorized$privacy_roster
  rows <- list()
  scratch <- tempfile('collection-tables-');dir.create(scratch,mode='0700')
  on.exit(unlink(scratch,recursive=TRUE),add=TRUE)
  for (i in seq_along(assets)) {
    asset <- assets[[i]]
    if (asset$source_kind != 'single_file' || length(records[[i]]$privacy_ids) != 1L)
      stop('A patient table requires one file and one patient per asset.',call.=FALSE)
    f <- asset$files[[1L]]
    format <- tolower(tools::file_ext(f$relative_path))
    if (!format %in% c('csv','parquet')) stop('Unsupported collection table format.',call.=FALSE)
    path <- file.path(scratch,paste0(i,'.',format))
    backend_get_file(authorized$backend,f$uri,path,version_id=f$version_id)
    if (file.info(path)$size != f$size ||
        !identical(digest::digest(file=path,algo='sha256'),f$sha256)) .snapshot_fail()
    data <- if (format == 'csv') utils::read.csv(path,stringsAsFactors=FALSE,check.names=FALSE) else
      as.data.frame(.imaging_read_parquet(path))
    if (!nrow(data) || anyDuplicated(names(data))) .snapshot_fail()
    if (!'sample_id' %in% names(data)) {
      candidates <- intersect(unlist(asset$derived_from),roster$sample_ids)
      if (!length(candidates)) candidates <- roster$sample_ids[roster$privacy_ids==asset$patient_id]
      if (length(candidates)!=1L) stop('Collection table needs an unambiguous source sample key.',call.=FALSE)
      data$sample_id <- candidates[[1L]]
    }
    mapped <- roster$privacy_ids[match(data$sample_id,roster$sample_ids)]
    if (anyNA(mapped) || any(mapped != asset$patient_id) ||
        ('patient_id' %in% names(data) && any(data$patient_id != mapped))) .snapshot_fail()
    data$patient_id <- NULL
    rows[[i]] <- data
  }
  columns <- unique(unlist(lapply(rows,names)))
  rows <- lapply(rows,function(data) {
    for (column in setdiff(columns,names(data))) data[[column]] <- NA
    data[,columns,drop=FALSE]
  })
  data <- do.call(rbind,rows)
  # A partial generation is a left join onto the admitted cohort. It never
  # changes the privacy roster; dsBase applies its normal complete-case gates.
  missing <- setdiff(roster$sample_ids,data$sample_id)
  if (length(missing)) {
    empty <- data[rep(NA_integer_,length(missing)),,drop=FALSE]
    empty$sample_id <- missing
    data <- rbind(data,empty)
  }
  rownames(data) <- NULL
  current <- parse_manifest(authorized$handle$manifest_uri,authorized$backend)
  if (!identical(current$.collection_sha256,manifest$.collection_sha256)) .snapshot_fail()
  data
}

# Generation state contains no Resource or credential. Find a matching admitted
# Resource only within the call's session environments, never a global cache.
.collection_generation_backend <- function(context) {
  if (identical(context$backend$type, "file")) return(storage_backend("file"))
  for (frame in rev(sys.frames())) {
    owners <- list(frame)
    if (exists("owner_env", frame, inherits = FALSE)) {
      candidate <- get("owner_env", frame, inherits = FALSE)
      if (is.environment(candidate)) owners <- c(owners, list(candidate))
    }
    for (owner in owners) {
      state <- tryCatch(.imaging_session_state(owner, create = FALSE), error = function(e) NULL)
      if (is.null(state)) next
      for (capability in ls(state$handles, all.names = TRUE)) {
        handle <- state$handles[[capability]]$handle
        if (is.list(handle) && identical(handle$manifest_uri, context$collection_uri) &&
            identical(handle$collection_snapshot$seal, context$collection_seal))
          return(handle$backend)
      }
    }
  }
  NULL
}

.collection_mask_index <- function(manifest, backend, group) {
  admission <- .imaging_privacy_admission(manifest, backend)
  snapshot <- .collection_snapshot(manifest, backend, admission)
  records <- snapshot$records_by_asset[[group]]
  if (!length(records)) stop("Mask asset index is invalid.", call. = FALSE)
  rows <- lapply(records, function(record) {
    if (record$source_kind != "single_file" || record$lineage_status != "current")
      stop("Mask asset index is invalid.", call. = FALSE)
    source <- intersect(unlist(record$derived_from), admission$roster$sample_ids)
    if (!length(source)) source <- admission$roster$sample_ids[
      admission$roster$privacy_ids == record$privacy_id]
    if (length(source) != 1L || length(record$privacy_ids) != 1L)
      stop("Mask source association is ambiguous.", call. = FALSE)
    data.frame(sample_id = source, uri = record$uri, content_hash = record$content_hash,
      size = record$size, source_kind = "mask_file", version_id = record$version_id %||% NA_character_)
  })
  index <- do.call(rbind, rows)
  if (anyDuplicated(index$sample_id)) stop("Mask source association is ambiguous.", call. = FALSE)
  index
}
