test_that("S3 staging pins version and content, repairs corruption atomically", {
  root <- withr::local_tempdir()
  withr::local_options(list(dsimaging.staging_dir = root))
  payloads <- list(v1 = charToRaw("image one"), v2 = charToRaw("image two"))
  calls <- character()
  fail_download <- FALSE
  testthat::local_mocked_bindings(backend_get_file = function(backend, uri, dest,
      overwrite = FALSE, version_id = NULL) {
    calls <<- c(calls, version_id)
    writeBin(if (fail_download) charToRaw("partial") else payloads[[version_id]], dest)
    invisible(dest)
  }, .package = "dsImaging")
  backend <- structure(list(type = "s3"), class = "dsimaging_backend")
  stage <- function(version) dsImaging:::.stage_backend_file_for_job(
    "s3://bucket/private.nii.gz", "patient-private", "study", backend,
    content_hash = digest::digest(payloads[[version]], algo = "sha256", serialize = FALSE),
    size = length(payloads[[version]]), version_id = version)
  first <- stage("v1"); second <- stage("v2")
  expect_false(identical(first, second))
  expect_identical(calls, c("v1", "v2"))
  expect_identical(stage("v1"), first)
  expect_length(calls, 2L)
  writeBin(charToRaw("corrupted"), first)
  expect_identical(stage("v1"), first)
  expect_identical(calls, c("v1", "v2", "v1"))
  expect_identical(readBin(first, "raw", n = 100L), payloads$v1)
  unlink(second); fail_download <- TRUE
  expect_error(stage("v2"), "integrity")
  expect_false(file.exists(second))
  expect_false(any(grepl("patient-private|private|download", list.files(root, recursive = TRUE))))
})
