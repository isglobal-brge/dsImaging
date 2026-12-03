# Module: Metadata Disclosure Control
# Shared helpers for safe metadata output across all DS packages.
# Applies DataSHIELD nfilter rules to count-bearing metadata.

#' Project one manifest/configuration value as a public identifier
#'
#' Invalid values are replaced rather than echoed because node-owned free-form
#' strings can otherwise smuggle storage paths or URIs through fields such as
#' asset kind, provider, model task, or modality.
#' @keywords internal
.safe_public_identifier <- function(value, default = NA_character_) {
  if (is.null(value) || is.list(value) || length(value) != 1L) return(default)
  value <- enc2utf8(as.character(value))
  valid <- !is.na(value) && nzchar(value) &&
    nchar(value, type = "bytes") <= 128L &&
    grepl("^[A-Za-z0-9][A-Za-z0-9._:-]*$", value) &&
    !grepl("..", value, fixed = TRUE) &&
    !grepl("^[A-Za-z][A-Za-z0-9+.-]*:", value)
  if (isTRUE(valid)) unname(value) else default
}

#' @keywords internal
.safe_public_identifiers <- function(values) {
  values <- unlist(values, use.names = FALSE)
  if (length(values) == 0L) return(character(0))
  projected <- vapply(values, .safe_public_identifier, character(1))
  unname(unique(projected[!is.na(projected)]))
}

#' Apply disclosure control to a count value
#'
#' Returns exact admitted counts or NA using the standard nfilter.subset.
#'
#' @param n Integer; the raw count.
#' @param profile Ignored compatibility argument; standard nfilter options apply.
#' @return Integer (exact) or NA_integer_ (hidden).
#' @export
safe_metadata_count <- function(n, profile = NULL) {
  if (length(n) != 1L || is.na(n) || n < .get_nfilter_subset()) return(NA_integer_)
  as.integer(n)
}

#' Apply disclosure control to a distribution table
#'
#' Withholds the table if any non-zero cell is below standard nfilter.tab.
#'
#' @param counts Named integer vector (class -> count).
#' @param profile Ignored compatibility argument; standard nfilter options apply.
#' @return Named vector with safe counts, or NULL if hidden.
#' @export
safe_metadata_distribution <- function(counts, profile = NULL) {
  # Like dsBase tables, zero is not a small non-zero cell. Withhold the
  # complete table when a non-zero cell is suppressed (no subtraction leak).
  if (!length(counts) || anyNA(counts) || any(counts > 0 & counts < .get_nfilter_tab())) return(NULL)
  counts
}

#' Apply disclosure control to a list of discovered levels
#'
#' Suppresses level lists that are too large or too dense.
#'
#' @param levels Character vector of discovered level names.
#' @param n_total Integer; total sample count.
#' @param profile Ignored compatibility argument; standard nfilter options apply.
#' @return Character vector (possibly truncated) or NULL if suppressed.
#' @export
safe_metadata_levels <- function(levels, n_total = NULL, profile = NULL) {

  max_levels <- as.integer(getOption("nfilter.levels.max",
    getOption("default.nfilter.levels.max", 40)))
  max_density <- as.numeric(getOption("nfilter.levels.density",
    getOption("default.nfilter.levels.density", 0.33)))

  n_levels <- length(levels)
  if (n_levels > max_levels) return(NULL)
  if (!is.null(n_total) && n_total > 0 && (n_levels / n_total) > max_density)
    return(NULL)

  levels
}

#' Sanitize a user-supplied string (nfilter.string)
#' @param x Character.
#' @return Character (truncated if too long) or NULL.
#' @export
safe_metadata_string <- function(x) {
  max_len <- as.integer(getOption("nfilter.string",
    getOption("default.nfilter.string", 80)))
  if (is.null(x) || !is.character(x)) return(NULL)
  if (nchar(x) > max_len) return(substr(x, 1, max_len))
  x
}

#' @keywords internal
.get_nfilter_subset <- function() {
  .normalise_nfilter_threshold(getOption("nfilter.subset", getOption("default.nfilter.subset", 3)))
}

#' @keywords internal
.get_nfilter_tab <- function() {
  .normalise_nfilter_threshold(getOption("nfilter.tab", getOption("default.nfilter.tab", 3)))
}

#' Validate a standard DataSHIELD count threshold; use its default if malformed.
#' @keywords internal
.normalise_nfilter_threshold <- function(value, fallback = 3L) {
  numeric_value <- tryCatch(
    suppressWarnings(as.numeric(value)),
    error = function(e) numeric(0))
  if (length(numeric_value) != 1L || is.na(numeric_value) ||
      !is.finite(numeric_value)) {
    return(as.integer(fallback))
  }
  numeric_value <- ceiling(numeric_value)
  if (numeric_value < 1) return(as.integer(fallback))
  if (numeric_value > .Machine$integer.max) return(.Machine$integer.max)
  as.integer(numeric_value)
}
