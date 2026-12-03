# Explicit integration check: missing Python is a failure, never a skipped test.
args <- commandArgs(trailingOnly = TRUE)
if (length(args) != 1L || !file.exists(args[[1L]]))
  stop("Usage: Rscript tools/validate-capabilities.R /absolute/locked/venv/bin/python")
suppressPackageStartupMessages(library(dsImaging))
root <- tempfile("dsimaging-capability-integration-")
dir.create(root)
local({
  on.exit(unlink(root, recursive = TRUE))
  options(dsimaging.analysis.home = root, dshpc.home = file.path(root, "dshpc"))
  first <- dsImaging::prepare("radiomics-cpu", python = args[[1L]], enable = TRUE)
  stopifnot(isTRUE(first$ready), isTRUE(first$validated))
  id <- first$runtime_fingerprint
  second <- dsImaging::prepare("segmentation-cpu", python = args[[1L]],
    variant = "threshold", enable = TRUE)
  stopifnot(isTRUE(second$ready))
  third <- dsImaging::doctor("radiomics-cpu")
  stopifnot(identical(id, third$runtime_fingerprint))
  public <- dsImaging::imagingCapabilitiesDS()
  stopifnot(!grepl(root, jsonlite::toJSON(public), fixed = TRUE),
    !grepl(args[[1L]], jsonlite::toJSON(public), fixed = TRUE))
  cat(jsonlite::toJSON(list(status = "passed", radiomics = first,
    threshold = second, unrelated_capability_identity_stable = TRUE),
    pretty = TRUE, auto_unbox = TRUE), "\n")
})
