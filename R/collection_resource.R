# Resource-only configuration; none of these functions are DataSHIELD methods.
.collection_resource_selector <- function(url) {
  fail <- function() stop("Invalid imaging collection resource URL.", call. = FALSE)
  body <- substring(url, nchar("imaging+collection://") + 1L)
  parts <- strsplit(body, "?", fixed = TRUE)[[1L]]
  if (length(parts) != 2L || !.collection_id(parts[[1L]], lower = TRUE)) fail()
  params <- list()
  for (pair in strsplit(parts[[2L]], "&", fixed = TRUE)[[1L]]) {
    equal <- regexpr("=", pair, fixed = TRUE)[[1L]]
    if (equal < 2L) fail()
    key <- utils::URLdecode(substr(pair, 1L, equal - 1L))
    val <- utils::URLdecode(substring(pair, equal + 1L))
    if (!key %in% c("manifest", "revision", "sha256", .s3_config_fields) ||
        key %in% names(params) || !.snapshot_scalar(val, empty = TRUE)) fail()
    params[[key]] <- val
  }
  if (!.snapshot_scalar(params$manifest) || !.collection_id(params$revision)) fail()
  location <- tryCatch(.collection_location(params$manifest), error = function(e) fail())
  if (!identical(location$revision, params$revision) ||
      !identical(location$collection_id, parts[[1L]]) ||
      (!is.null(params$sha256) && !.collection_hash(params$sha256))) fail()
  s3 <- startsWith(params$manifest, "s3://")
  if (!s3 && !startsWith(params$manifest, "/")) fail()
  if (s3) {
    parsed <- .parse_s3_uri(params$manifest)
    if (!grepl("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", parsed$bucket)) fail()
    .validate_s3_config(params)
  } else if (length(intersect(names(params), .s3_config_fields))) fail()
  list(transport = "direct", dataset_id = params$revision,
    parsed = list(dataset_id = params$revision, collection_id = parts[[1L]],
      collection = TRUE, s3 = s3, params = params))
}

#' Create a pinned collection Resource from manager settings
#'
#' Administrator API. Paste the settings JSON printed by dsimaging-admin, or
#' pass its parsed list. Both 0.4.0 handoffs and native collection handoffs are
#' accepted. The released relational manifest is selected automatically;
#' filesystem resources need no registry or options. Credentials belong only
#' in this Resource. For temporary credentials, secret may be a JSON object
#' with secret_access_key and session_token. For an SDK profile, use a JSON
#' secret with profile; an empty identity/secret uses the node IAM chain.
#'
#' Armadillo managers upload the resulting JSON as a protected rawfile Resource
#' with format dsimaging-collection:1. Its injected JWT authenticates that file
#' only, and is never passed to S3.
#' @param settings Manager settings JSON or parsed list.
#' @param identity Optional S3 access key, stored only on the Resource.
#' @param secret Optional S3 secret or credential JSON, stored only on the Resource.
#' @param name Optional Resource name.
#' @return A resourcer Resource; register it in Opal or serialize for Armadillo.
#' @export
imaging_collection_resource <- function(settings, identity = NULL, secret = NULL, name = NULL) {
  if (is.character(settings) && length(settings) == 1L)
    settings <- jsonlite::fromJSON(settings, simplifyVector = FALSE)
  if (!is.list(settings)) stop("Invalid collection settings.", call. = FALSE)
  resource <- settings$resource %||% list()
  uri <- settings$collection_uri %||% settings$manifest_uri
  if (!.snapshot_scalar(uri)) stop("Collection settings need a manifest URI.", call. = FALSE)
  uri <- sub("/(resource|manifest)[.]ya?ml$", "/collection.json", uri)
  location <- .collection_location(uri)
  if (!is.null(settings$revision) && !identical(settings$revision, location$revision)) .snapshot_fail()
  if (!is.null(settings$collection_id) && !identical(settings$collection_id, location$collection_id)) .snapshot_fail()
  params <- list(manifest = uri, revision = location$revision)
  if (!is.null(settings$manifest_sha256)) params$sha256 <- settings$manifest_sha256
  if (startsWith(uri, "s3://")) {
    previous <- if (.snapshot_scalar(resource$url) && startsWith(resource$url, "imaging+dataset://"))
      .parse_imaging_url(resource$url)$params else list()
    config <- settings$s3 %||% settings$storage %||% list()
    # Armadillo 0.4.0 handoffs carry the S3 route in the printed registry
    # fragment; the marker URL itself names the Armadillo service.
    entries <- Filter(function(x) is.list(x) && identical(x$manifest_uri, settings$manifest_uri),
      settings$registry %||% list())
    route <- if (length(entries) == 1L) entries[[1L]] else list()
    for (field in .s3_config_fields) {
      value <- config[[field]] %||% previous[[field]] %||% route[[field]]
      if (!is.null(value)) params[[field]] <- value
    }
  }
  query <- paste(vapply(names(params), function(key) paste0(key, "=",
    utils::URLencode(as.character(params[[key]]), reserved = TRUE)), character(1)), collapse = "&")
  url <- paste0("imaging+collection://", location$collection_id, "?", query)
  .collection_resource_selector(url)
  resourcer::newResource(name = name %||% resource$name %||% location$collection_id,
    url = url, identity = identity %||% resource$identity,
    secret = secret %||% resource$secret)
}

.read_armadillo_collection_resource <- function(resource) {
  # Armadillo rewrites the rawfile URL and supplies a scoped internal JWT.
  # Only the protected descriptor's identity/secret are storage credentials.
  tryCatch(.s3_quiet_call(function() {
    if (!.snapshot_scalar(resource$url) || !grepl("^https?://", resource$url)) .snapshot_fail()
    headers <- if (.snapshot_scalar(resource$secret))
      httr::add_headers(Authorization = paste("Bearer", resource$secret)) else httr::add_headers()
    response <- httr::GET(resource$url, headers, httr::timeout(30),
      httr::config(followlocation = 0L, maxfilesize = 65536))
    httr::stop_for_status(response)
    body <- httr::content(response, as = "raw")
    if (length(body) > 65536L) .snapshot_fail()
    value <- jsonlite::fromJSON(rawToChar(body), simplifyVector = FALSE)
    if (!is.list(value) || !.snapshot_scalar(value$url) ||
        !startsWith(value$url, "imaging+collection://")) .snapshot_fail()
    result <- resourcer::newResource(name = value$name, url = value$url,
      identity = value$identity, secret = value$secret)
    .validate_imaging_resource_object(result)
    result
  }), error = function(e) stop("Imaging collection Resource is unavailable.", call. = FALSE))
}
