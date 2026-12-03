# Versioned same-site contract for trusted DataSHIELD packages. Analyst objects
# carry only a random session capability; routes and credentials stay private.

#' Assign an opaque imaging input reference
#'
#' Creates a revocable reference to a complete admitted source or derived asset.
#' The reference is meaningful only in this server session. It contains no
#' image bytes, paths, credentials, patient IDs, or transferable worker access.
#' @param handle_symbol Authorized imaging handle symbol.
#' @param asset Source asset name or opaque derived asset ID.
#' @return An opaque object for DataSHIELD assignment only.
#' @export
imagingReferenceDS <- function(handle_symbol, asset = "images") {
  .dsimaging_require_literal_arguments()
  owner_env <- parent.frame()
  authorized <- .authorized_imaging_dataset(handle_symbol, owner_env = owner_env)
  asset <- .imaging_safe_name(asset, "asset")
  selected <- .imaging_reference_asset(authorized, asset)
  token <- paste0("imgr_", gsub("-", "", paste0(
    uuid::UUIDgenerate(), uuid::UUIDgenerate()), fixed = TRUE))
  state <- .imaging_session_state(owner_env, create = TRUE)
  references <- state$references
  references[[token]] <- list(handle_symbol = handle_symbol,
    handle_capability = authorized$handle_capability, asset = asset,
    identity = selected$identity)
  structure(list(capability = token), class = "dsimaging_reference_v1")
}

.imaging_reference_asset <- function(authorized, asset) {
  if (asset %in% names(authorized$manifest$assets)) {
    snapshot <- authorized$handle$collection_snapshot
    records <- snapshot$records_by_asset[[asset]]
    if (is.null(records) && identical(asset, "images")) records <- snapshot$records
    if (is.null(records)) {
      # Some source mask manifests retain a separately indexed mask root.
      map <- .imaging_worker_collection_map(authorized,
        list(assets = authorized$manifest$assets[asset]))
      records <- map$records_by_asset[[asset]]
    }
    if (!is.list(records) || !length(records))
      stop("Imaging source reference requires a complete admitted index.", call. = FALSE)
    if (any(vapply(records, function(record) identical(record$lineage_status, "stale"), logical(1))))
      stop("Imaging derived generation is stale.", call. = FALSE)
    source <- authorized$manifest$assets[[asset]]
    return(list(kind = source$kind %||% source$type,
      identity = compute_derivation_hash(contract = "reference-source-v1",
        seal = authorized$collection_seal, asset = asset, records = records),
      records = records, asset = source))
  }
  if (!grepl("^asset_[0-9a-f]{32}$", asset))
    stop("Imaging reference asset is unavailable.", call. = FALSE)
  db <- .asset_db_connect()
  on.exit(.asset_db_close(db), add = TRUE)
  selected <- .resolve_asset_by_id_or_alias(db, authorized$dataset_id,
    asset, authorized = authorized)
  if (is.null(selected) || !identical(selected$status, "active"))
    stop("Imaging reference asset is unavailable.", call. = FALSE)
  if (identical(selected$kind, "voxel_map_root")) {
    selected$voxel_manifest <- tryCatch(suppressWarnings(.imaging_voxel_manifest(selected$path_or_root,
      sample_ids = authorized$privacy_roster$sample_ids, verify_values = FALSE)),
      error = function(e) stop("Voxel map reference is unavailable.", call. = FALSE))
    return(list(kind = selected$kind, asset = selected, records = NULL,
      identity = compute_derivation_hash(contract = "reference-voxel-v1",
        seal = authorized$collection_seal, asset = selected$asset_id,
        derivation_hash = selected$derivation_hash, manifest = selected$voxel_manifest)))
  }
  list(kind = selected$kind, asset = selected, records = NULL,
    identity = compute_derivation_hash(contract = "reference-derived-v1",
      seal = authorized$collection_seal, asset = selected$asset_id,
      derivation_hash = selected$derivation_hash))
}

.imaging_require_server_consumer <- function() {
  callers <- vapply(seq_len(sys.nframe()), function(frame) {
    fn <- sys.function(frame)
    env <- environment(fn)
    if (isNamespace(env)) getNamespaceName(env) else ""
  }, character(1))
  trusted <- startsWith(callers, "ds") & !endsWith(callers, "Client") &
    !callers %in% c("dsImaging", "DSI", "DSLite")
  if (!any(trusted)) stop(
    "Image references are available only to trusted server packages.", call. = FALSE)
  invisible(TRUE)
}

#' Resolve an image reference inside a trusted server package
#'
#' This is an R package integration API, never a DataSHIELD method. The caller
#' must retain this result at the site, revalidate after reading/staging, verify
#' each file against the admitted hash/version, and implement its own patient
#' disclosure controls. No Python or compute runtime is loaded.
#' @param reference_symbol Session symbol assigned by imagingReferenceDS.
#' @param owner_env Explicit DataSHIELD session environment.
#' @return Private version-1 contract with complete roster, privacy policy,
#'   backend, admitted source records or derived descriptor, and collection seal.
#' @export
imagingResolveReference <- function(reference_symbol, owner_env) {
  .imaging_require_server_consumer()
  .resolve_imaging_reference(reference_symbol, owner_env)
}

.resolve_imaging_reference <- function(reference_symbol, owner_env) {
  if (!is.environment(owner_env) || !.snapshot_scalar(reference_symbol) ||
      !exists(reference_symbol, owner_env, inherits = FALSE))
    stop("Imaging reference is unavailable.", call. = FALSE)
  object <- get(reference_symbol, owner_env, inherits = FALSE)
  valid <- inherits(object, "dsimaging_reference_v1") && is.list(object) &&
    identical(names(object), "capability") && .snapshot_scalar(object$capability) &&
    grepl("^imgr_[0-9a-f]{64}$", object$capability)
  if (!valid) stop("Imaging reference is unavailable.", call. = FALSE)
  state <- .imaging_session_state(owner_env, create = FALSE)
  entry <- if (is.null(state)) NULL else state$references[[object$capability]]
  if (!is.list(entry)) stop("Imaging reference is unavailable.", call. = FALSE)
  authorized <- .authorized_imaging_dataset(entry$handle_symbol,
    owner_env = owner_env)
  if (!identical(authorized$handle_capability, entry$handle_capability))
    stop("Imaging reference was revoked.", call. = FALSE)
  selected <- .imaging_reference_asset(authorized, entry$asset)
  if (!identical(selected$identity, entry$identity))
    stop("Imaging reference changed after admission.", call. = FALSE)
  list(contract = "dsimaging-reference", version = 1L,
    kind = selected$kind, identity = selected$identity,
    collection_seal = authorized$collection_seal,
    privacy = authorized$privacy, roster = authorized$privacy_roster,
    backend = authorized$backend, records = selected$records,
    asset = selected$asset,
    relations = authorized$handle$collection_snapshot$relations %||% NULL)
}
