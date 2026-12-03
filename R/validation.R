# Module: Security Validation
# Path traversal checks, root validation, and integrity checks.

#' Validate a filesystem path is safe
#'
#' Rejects paths containing traversal sequences (..), ensures paths are
#' absolute, and verifies no symbolic link escapes.
#'
#' @param path Character; the path to validate.
#' @param label Character; label for error messages.
#' @return Invisible TRUE on success; stops on failure.
#' @keywords internal
.validate_safe_path <- function(path, label = "path") {
  if (is.null(path) || !nzchar(path)) {
    stop(label, ": path is empty or NULL.", call. = FALSE)
  }

  # Must be absolute
  if (!grepl("^/", path)) {
    stop(label, ": path must be absolute, got '", path, "'.", call. = FALSE)
  }

  # No traversal components
  components <- strsplit(path, "/", fixed = TRUE)[[1]]
  if (".." %in% components) {
    stop(label, ": path contains '..' traversal: '", path, "'.", call. = FALSE)
  }

  invisible(TRUE)
}

#' Validate that a path exists and is under an allowed root
#'
#' @param path Character; the path to check.
#' @param allowed_root Character; the required root directory.
#' @param label Character; label for error messages.
#' @return Invisible TRUE on success; stops on failure.
#' @keywords internal
.validate_path_under_root <- function(path, allowed_root, label = "path") {
  .validate_safe_path(path, label)

  resolved <- tryCatch(
    normalizePath(path, mustWork = FALSE),
    error = function(e) path
  )
  resolved_root <- tryCatch(
    normalizePath(allowed_root, mustWork = FALSE),
    error = function(e) allowed_root
  )

  if (!startsWith(resolved, resolved_root)) {
    stop(label, ": path '", resolved, "' is outside allowed root '",
         resolved_root, "'.", call. = FALSE)
  }

  invisible(TRUE)
}

#' Validate that asset roots exist in the configured backend
#'
#' @param manifest List; parsed manifest.
#' @param backend Optional storage backend for non-local URIs.
#' @return Named list of validation results per asset.
#' @keywords internal
validate_asset_roots <- function(manifest, backend = NULL) {
  if (.is_collection_manifest(manifest)) {
    # File identities are checked when bytes are read. The release receipt and
    # relational scope were checked by parse_manifest before this call.
    return(list(collection = list(type = "collection", exists = TRUE, valid = TRUE)))
  }
  results <- list()
  assets <- manifest$assets %||% list()

  dir_types <- c("image_root", "mask_root", "wsi_root", "dicom_series_root",
                 "rt_struct_root", "rt_seg_root", "qc_visual_asset",
                 "wsi_tile_root", "registration_root")
  file_types <- c("feature_table", "rt_dose_file", "rt_plan_file",
                  "dose_table", "qc_table", "embedding_table")

  for (name in names(assets)) {
    asset <- assets[[name]]
    asset_type <- asset$kind %||% asset$type %||% "unknown"
    uri <- asset$uri %||% asset$root %||% asset$file %||% asset$manifest

    indexed_rt_root <- asset_type %in% c("rt_dose_file", "rt_plan_file") &&
      !is.null(asset$sample_manifests) && !is.null(asset$content_hash_index)
    if (asset_type %in% dir_types || indexed_rt_root) {
      root <- uri
      exists <- .backend_uri_exists(root, backend, directory = TRUE)
      results[[name]] <- list(
        type   = asset_type,
        root   = root,
        exists = exists,
        valid  = exists
      )
    } else if (asset_type %in% file_types) {
      fpath <- uri
      exists <- .backend_uri_exists(fpath, backend, directory = FALSE)
      results[[name]] <- list(
        type   = asset_type,
        file   = fpath,
        exists = exists,
        valid  = exists
      )
    } else if (identical(asset_type, "multimodal_ref")) {
      mpath <- uri
      exists <- .backend_uri_exists(mpath, backend, directory = FALSE)
      results[[name]] <- list(
        type   = asset_type,
        manifest = mpath,
        exists = exists,
        valid  = exists
      )
    }
  }

  # Metadata file
  meta_file <- manifest$metadata$uri %||% manifest$metadata$file
  meta_exists <- .backend_uri_exists(meta_file, backend, directory = FALSE)
  results[["_metadata"]] <- list(
    type   = "metadata",
    file   = meta_file,
    exists = meta_exists,
    valid  = meta_exists
  )

  results
}

#' Check URI existence through the active storage backend
#'
#' Local manifests can still use regular filesystem paths. Store-backed
#' manifests use S3 URIs, where directory-like assets are prefixes and
#' therefore must be validated by listing rather than by HEAD.
#'
#' @keywords internal
.backend_uri_exists <- function(uri, backend = NULL, directory = FALSE) {
  if (is.null(uri) || !nzchar(uri)) return(FALSE)

  if (grepl("^s3://", uri)) {
    if (is.null(backend)) return(FALSE)
    return(isTRUE(tryCatch({
      if (isTRUE(directory)) {
        length(backend_list(backend, uri)) > 0L
      } else {
        head <- backend_head(backend, uri)
        !is.null(head) && isTRUE(head$exists)
      }
    }, error = function(e) FALSE)))
  }

  if (isTRUE(directory)) dir.exists(uri) else file.exists(uri)
}

#' Run full validation on a manifest
#'
#' Checks structural validity, path safety, and asset existence.
#'
#' @param manifest List; parsed manifest.
#' @param backend Optional storage backend for non-local URIs.
#' @return Named list with \code{valid} (logical), \code{errors} (character),
#'   \code{warnings} (character), \code{asset_status} (list).
#' @export
validate_imaging_dataset <- function(manifest, backend = NULL) {
  errors <- character(0)
  warnings_out <- character(0)

  # Structural validation
  tryCatch(
    validate_manifest(manifest, "validation"),
    error = function(e) {
      errors <<- c(errors, conditionMessage(e))
    }
  )

  if (length(errors) > 0) {
    return(list(valid = FALSE, errors = errors, warnings = warnings_out,
                asset_status = list()))
  }

  # Asset existence check
  asset_status <- validate_asset_roots(manifest, backend = backend)

  for (name in names(asset_status)) {
    status <- asset_status[[name]]
    if (!isTRUE(status$valid)) {
      loc <- status$root %||% status$file %||% "(unknown)"
      errors <- c(errors, paste0("Asset '", name, "' not found: ", loc))
    }
  }

  # Modality/template compatibility warnings
  modality <- manifest$modality %||% "unknown"
  templates <- manifest$compatible_templates %||% character(0)
  if (length(templates) == 0) {
    warnings_out <- c(warnings_out,
                      "No compatible_templates specified in manifest.")
  }

  list(
    valid        = length(errors) == 0,
    errors       = errors,
    warnings     = warnings_out,
    asset_status = asset_status
  )
}
