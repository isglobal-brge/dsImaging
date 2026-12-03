# Module: S3 Backend Operations
#
# Low-level S3 operations via the Paws AWS SDK. All functions are internal.
# The public API is in backend.R.

#' Parse an S3 URI into bucket and key
#' @param uri Character; "s3://bucket/key/path"
#' @return Named list: bucket, key.
#' @keywords internal
.parse_s3_uri <- function(uri) {
  if (!grepl("^s3://", uri))
    stop("Not an S3 URI: ", uri, call. = FALSE)
  stripped <- sub("^s3://", "", uri)
  slash_pos <- regexpr("/", stripped)
  if (slash_pos == -1L) {
    return(list(bucket = stripped, key = ""))
  }
  list(
    bucket = substr(stripped, 1, slash_pos - 1),
    key = substr(stripped, slash_pos + 1, nchar(stripped))
  )
}

#' Build an S3 URI from bucket and key
#' @keywords internal
.build_s3_uri <- function(bucket, key) {
  if (!nzchar(key)) return(paste0("s3://", bucket))
  paste0("s3://", bucket, "/", key)
}

# Paws uses AWS endpoint rules and a refreshing credential provider chain.
# Endpoint construction is independent of the region used for SigV4 signing.
.s3_config_fields <- c("endpoint", "region", "addressing_style",
  "sse", "kms_key_id", "use_dual_stack")

.validate_s3_config <- function(config) {
  endpoint <- config$endpoint %||% ""
  if (!.snapshot_scalar(endpoint, 512L, empty = TRUE) ||
      (nzchar(endpoint) && !grepl(
        "^https?://[A-Za-z0-9][A-Za-z0-9.-]*(?::[0-9]{1,5})?$", endpoint, perl = TRUE)))
    stop("Invalid S3 endpoint.", call. = FALSE)
  if (!is.null(config$region) && (!.snapshot_scalar(config$region, 64L, empty = TRUE) ||
      (nzchar(config$region) && !grepl("^[a-z0-9-]+$", config$region))))
    stop("Invalid S3 signing region.", call. = FALSE)
  if (!(config$addressing_style %||% "auto") %in% c("auto", "path", "virtual"))
    stop("Invalid S3 addressing style.", call. = FALSE)
  if (!is.null(config$sse) && !config$sse %in% c("AES256", "aws:kms", "aws:kms:dsse"))
    stop("Invalid S3 encryption configuration.", call. = FALSE)
  invisible(TRUE)
}

.s3_client <- function(config) {
  .validate_s3_config(config)
  endpoint <- config$endpoint %||% ""
  # The old manager used the commercial global endpoint as an SDK-default
  # placeholder. Let endpoint rules select the signing region's partition.
  if (endpoint %in% c("https://s3.amazonaws.com", "http://s3.amazonaws.com")) endpoint <- ""
  style <- config$addressing_style %||% "auto"
  credentials <- list()
  ak <- config$access_key %||% ""
  sk <- config$secret_key %||% ""
  if (xor(nzchar(ak), nzchar(sk))) stop("Incomplete S3 credentials.", call. = FALSE)
  if (nzchar(ak)) credentials$creds <- list(access_key_id = ak,
    secret_access_key = sk, session_token = config$session_token %||% "")
  if (.snapshot_scalar(config$profile)) credentials$profile <- config$profile
  settings <- list(credentials = credentials, endpoint = endpoint,
    region = if (identical(config$region, "")) "us-east-1" else
      .auto_region(endpoint, config$region), max_retries = 2L,
    connect_timeout = 15, sts_regional_endpoint = "regional",
    request_checksum_calculation = "when_required",
    s3_force_path_style = style == "path" || (style == "auto" && nzchar(endpoint)),
    s3_virtual_address = style == "virtual",
    use_dual_stack = identical(tolower(as.character(config$use_dual_stack)), "true"))
  paws.storage::s3(config = settings)
}

.s3_operation <- function(config, fn) {
  # Nested STS clients must use the same selected profile and signing region.
  # Restore process state before returning; credential bytes never enter envvars.
  selected <- c(AWS_STS_REGIONAL_ENDPOINTS = "regional")
  if (.snapshot_scalar(config$region, empty = TRUE)) {
    region <- if (nzchar(config$region)) config$region else "us-east-1"
    selected <- c(selected, AWS_REGION = region, AWS_DEFAULT_REGION = region)
  }
  if (.snapshot_scalar(config$profile)) selected <- c(selected, AWS_PROFILE = config$profile)
  previous <- stats::setNames(Sys.getenv(names(selected), unset = NA_character_), names(selected))
  on.exit({
    Sys.unsetenv(names(previous)[is.na(previous)])
    kept <- previous[!is.na(previous)]
    if (length(kept)) do.call(Sys.setenv, as.list(kept))
  }, add = TRUE)
  do.call(Sys.setenv, as.list(selected))
  .s3_call(fn)
}

#' Download an S3 object to a local file
#' @keywords internal
.s3_download <- function(config, bucket, key, dest, version_id = NULL, range = NULL) {
  if (!is.null(version_id) && !.snapshot_scalar(version_id, 1024L))
    stop("S3 object version is invalid.", call. = FALSE)
  if (!is.null(range) && (!is.numeric(range) || length(range) != 2L ||
      anyNA(range) || any(!is.finite(range)) || any(range < 0) ||
      any(range %% 1 != 0) || range[[2L]] < range[[1L]]))
    stop("S3 byte range is invalid.", call. = FALSE)
  .s3_operation(config, function() {
    client <- .s3_client(config)
    client$download_file(Bucket = bucket, Key = key, Filename = dest,
      VersionId = version_id, Range = if (is.null(range)) NULL else
        paste0("bytes=", format(range[[1L]], scientific = FALSE), "-", format(range[[2L]], scientific = FALSE)))
  })
}

#' Upload a local file to S3
#' @keywords internal
.s3_upload <- function(config, local_path, bucket, key) {
  .s3_operation(config, function() .s3_client(config)$put_object(
    Bucket = bucket, Key = key, Body = local_path,
    ServerSideEncryption = config$sse, SSEKMSKeyId = config$kms_key_id))
}

#' HEAD request on S3 object
#' @return list(exists, size, last_modified) or NULL for a confirmed missing key.
#' @keywords internal
.s3_head <- function(config, bucket, key, version_id = NULL) {
  .s3_operation(config, function() {
    resp <- tryCatch(.s3_client(config)$head_object(Bucket = bucket, Key = key,
      VersionId = version_id), error = function(e) {
        if (inherits(e, "http_404")) return(NULL)
        stop(e)
      })
    if (is.null(resp)) return(NULL)
    list(exists = TRUE, size = as.numeric(resp$ContentLength),
      last_modified = resp$LastModified, version_id = resp$VersionId,
      etag = resp$ETag, checksum_sha256 = resp$ChecksumSHA256)
  })
}

#' List objects under a prefix with continuation tokens
#' @keywords internal
.s3_list <- function(config, bucket, prefix) {
  .s3_operation(config, function() {
    client <- .s3_client(config)
    keys <- character()
    token <- NULL
    repeat {
      resp <- client$list_objects_v2(Bucket = bucket, Prefix = prefix,
        MaxKeys = 1000L, ContinuationToken = token)
      keys <- c(keys, vapply(resp$Contents, `[[`, character(1), "Key"))
      if (!isTRUE(resp$IsTruncated)) break
      next_token <- resp$NextContinuationToken
      if (!.snapshot_scalar(next_token) || identical(token, next_token))
        stop("Invalid S3 continuation token.", call. = FALSE)
      token <- next_token
    }
    keys
  })
}

#' Preserve an explicit signing region independently of the S3 hostname
#' @keywords internal
.auto_region <- function(endpoint, explicit_region = NULL) {
  if (!is.null(explicit_region)) return(explicit_region)
  # Empty lets the SDK profile / environment / partition resolver decide.
  ""
}

#' Resolve S3 credentials from ref or env vars
#'
#' Resolution order:
#'   1. Named credential in getOption("dsimaging.credentials")
#'   2. Named credential persisted under dsimaging.credentials_path
#'   3. Environment variables (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY)
#'
#' @param ref Character or NULL; credential reference name.
#' @return Named list: access_key, secret_key, endpoint, region.
#' @keywords internal
.resolve_s3_credentials <- function(ref = NULL) {
  if (!is.null(ref) && nzchar(ref)) {
    cred <- getOption("dsimaging.credentials", list())[[ref]] %||%
      .load_persisted_s3_credential(ref)
    if (is.null(cred)) stop("Named S3 credentials are unavailable.", call. = FALSE)
    result <- cred[intersect(names(cred), c(.s3_config_fields, "profile", "session_token"))]
    result$access_key <- cred$access_key %||% cred$identity
    result$secret_key <- cred$secret_key %||% cred$secret
    return(result)
  }
  # An absent reference deliberately delegates to the SDK's refreshing chain.
  list(endpoint = Sys.getenv("AWS_S3_ENDPOINT", ""))
}

#' Persist S3 credentials for worker-side dataset resolution
#' @keywords internal
.persist_s3_credential <- function(ref, cred) {
  if (is.null(ref) || !nzchar(ref) || is.null(cred)) return(invisible(FALSE))
  path <- .imaging_credentials_path()
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE,
             mode = "0700")
  tryCatch(Sys.chmod(dirname(path), "0700", use_umask = FALSE),
           error = function(e) NULL)
  lock_path <- paste0(path, ".lock")
  deadline <- Sys.time() + 5
  repeat {
    if (isTRUE(dir.create(lock_path, showWarnings = FALSE, mode = "0700"))) {
      break
    }
    if (Sys.time() >= deadline) {
      stop("Credential store is busy.", call. = FALSE)
    }
    Sys.sleep(0.02)
  }
  on.exit(unlink(lock_path, recursive = TRUE, force = TRUE), add = TRUE)

  store <- tryCatch({
    if (file.exists(path)) yaml::yaml.load_file(path) else list()
  }, error = function(e) {
    stop("Credential store is unavailable.", call. = FALSE)
  })
  if (is.null(store) || !is.list(store)) {
    stop("Credential store is unavailable.", call. = FALSE)
  }
  store[[ref]] <- c(cred[intersect(names(cred), c("profile", "session_token",
    "addressing_style", "sse", "kms_key_id", "use_dual_stack"))], list(
    access_key = cred$access_key %||% cred$identity,
    secret_key = cred$secret_key %||% cred$secret,
    endpoint = cred$endpoint %||% NULL,
    region = cred$region %||% NULL
  ))
  tmp <- tempfile(pattern = ".credentials-", tmpdir = dirname(path),
                  fileext = ".yaml")
  on.exit(unlink(tmp, force = TRUE), add = TRUE)
  yaml::write_yaml(store, tmp)
  tryCatch(Sys.chmod(tmp, "0600", use_umask = FALSE),
           error = function(e) NULL)
  if (!file.rename(tmp, path)) {
    stop("Could not atomically update credential store.", call. = FALSE)
  }
  invisible(TRUE)
}

#' @keywords internal
.load_persisted_s3_credential <- function(ref) {
  path <- .imaging_credentials_path()
  if (!file.exists(path)) return(NULL)
  store <- tryCatch(yaml::yaml.load_file(path), error = function(e) NULL)
  if (is.null(store) || !is.list(store)) return(NULL)
  store[[ref]]
}

#' Read S3 credentials directly from a resourcer Resource object
#'
#' The resource is the single source of truth: identity/secret are read from
#' it on demand and never copied into options, disk, or the backend. Several
#' field names are tried because Opal's credential mapping may populate
#' different ones (identity/secret vs identifier/password, etc.).
#'
#' @param resource A resourcer Resource object.
#' @return Named list: access_key, secret_key (empty strings if absent).
#' @keywords internal
.resource_s3_credentials <- function(resource) {
  ak <- ""
  for (field in c("identity", "identifier", "access_key", "username")) {
    v <- tryCatch(resource[[field]], error = function(e) NULL)
    if (!is.null(v) && nzchar(v)) { ak <- v; break }
  }
  sk <- ""
  for (field in c("secret", "password", "secret_key")) {
    v <- tryCatch(resource[[field]], error = function(e) NULL)
    if (!is.null(v) && nzchar(v)) { sk <- v; break }
  }
  token <- tryCatch(resource[["session_token", exact = TRUE]], error = function(e) NULL)
  profile <- NULL
  if (startsWith(sk, "{")) {
    payload <- tryCatch(jsonlite::fromJSON(sk, simplifyVector = FALSE), error = function(e) NULL)
    if (!is.list(payload) || any(!names(payload) %in% c("secret_access_key", "session_token", "profile")) ||
        any(!vapply(payload, .snapshot_scalar, logical(1), max_bytes = 16384L)))
      stop("Invalid S3 resource credentials.", call. = FALSE)
    sk <- payload$secret_access_key %||% ""
    token <- payload$session_token
    profile <- payload$profile
  }
  list(access_key = ak, secret_key = sk, session_token = token, profile = profile)
}

#' Keep an S3 backend safe for a private, session-bound handle
#'
#' A Resource object may remain referenced by the package-private handle
#' registry so same-session consumers can fetch collection objects lazily. Its
#' credentials are never copied to options, disk, descriptors, or job records.
#' Durable worker contexts are handled separately by
#' `.portable_backend_context()` and require administrator-managed
#' credentials.
#' @keywords internal
.sanitize_imaging_backend <- function(backend, dataset_id) {
  if (is.null(backend) || !identical(backend$type, "s3")) return(backend)
  cfg <- backend$config %||% list()
  raw_fields <- c("access_key", "secret_key", "identity", "secret",
                  "password", "session_token")
  if (any(raw_fields %in% names(cfg))) {
    stop("Raw storage credentials are not accepted in imaging backends.",
         call. = FALSE)
  }
  ref <- cfg$credentials_ref %||% NULL
  clean <- cfg[intersect(names(cfg), c(.s3_config_fields,
    "credentials_ref", "uri_prefix", "manifest_sha256"))]
  if (!is.null(cfg$resource)) clean$resource <- cfg$resource
  storage_backend("s3", config = clean)
}

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

#' Extract base_url from endpoint (strip scheme)
#' @keywords internal
.s3_base_url <- function(endpoint) {
  if (is.null(endpoint) || !nzchar(endpoint)) return("")
  sub("^https?://", "", endpoint)
}

#' Determine if endpoint uses HTTPS
#' @keywords internal
.s3_use_https <- function(endpoint) {
  if (is.null(endpoint) || !nzchar(endpoint)) return(TRUE)
  !grepl("^http://", endpoint)
}

#' Wrapper for SDK calls with error handling
#' @keywords internal
.s3_quiet_call <- function(fn) {
  if (!is.function(fn)) {
    stop("Invalid S3 operation.", call. = FALSE)
  }
  result <- NULL
  invisible(utils::capture.output(
    result <- withCallingHandlers(
      suppressMessages(fn()),
      warning = function(w) invokeRestart("muffleWarning")),
    type = "output"))
  result
}

#' Wrapper for SDK calls with error handling
#' @keywords internal
.s3_call <- function(fn) {
  tryCatch(.s3_quiet_call(fn), error = function(e) {
    stop("S3 operation failed.", call. = FALSE)
  })
}
