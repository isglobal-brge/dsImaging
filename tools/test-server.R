# Run from the package root with an explicitly prepared R_LIBS_USER and Python.
# No skipped assertion counts as successful coverage. The separate live MinIO
# job can be explicitly excluded; its absence is then recorded in the report.
if (!requireNamespace("testthat", quietly = TRUE))
  stop("Install the declared testthat dependency before running server tests.")
excluded <- strsplit(Sys.getenv("DSIMAGING_TEST_EXCLUDE", ""), ",", fixed = TRUE)[[1L]]
excluded <- excluded[nzchar(excluded)]
if (any(!excluded %in% "s3-minio")) stop("Only the separate s3-minio job may be excluded.")
files <- list.files("tests/testthat", "^test-.*[.]R$")
names <- sub("[.]R$", "", sub("^test-", "", files))
selected <- setdiff(names, excluded)
if (length(excluded)) cat("Explicitly unexecuted coverage:", paste(excluded, collapse = ", "), "\n")
results <- testthat::test_local(".", reporter = "summary", stop_on_failure = FALSE,
  load_package = if (Sys.getenv("DSIMAGING_TEST_INSTALLED", "") == "1") "installed" else "source",
  filter = paste0("^(", paste(selected, collapse = "|"), ")$"))
cases <- as.data.frame(results)
coverage <- list(R = as.character(getRversion()),
  files = length(unique(cases$file)), tests = nrow(cases),
  assertions_passed = sum(cases$passed), assertions_failed = sum(cases$failed),
  errors = sum(cases$error), skipped = sum(cases$skipped),
  warnings = sum(cases$warning), explicitly_unexecuted = excluded)
cat("\nServer coverage:\n")
print(coverage)
report <- Sys.getenv("DSIMAGING_TEST_REPORT", "")
if (nzchar(report)) jsonlite::write_json(coverage, report, auto_unbox = TRUE, pretty = TRUE)
if (any(unlist(coverage[c("assertions_failed", "errors", "skipped", "warnings")]) > 0))
  stop("Server test coverage contains failures, skips or warnings.")
