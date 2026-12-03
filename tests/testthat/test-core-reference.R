test_that("image references preserve admission and revoke with their handle", {
  root <- withr::local_tempdir()
  collection <- write_test_imaging_collection(root, "references",
    data.frame(sample_id = paste0("S", 1:3), patient_id = paste0("P", 1:3)))
  handle <- dsImaging:::.make_imaging_handle(
    imaging_dataset_descriptor(collection$manifest), "img",
    backend = storage_backend("file"), manifest_uri = collection$manifest_path,
    require_snapshot = TRUE)
  env <- new.env(parent = globalenv())
  env$img <- dsImaging:::.register_imaging_handle(handle, env)
  env$input <- eval(quote(imagingReferenceDS("img")), env)
  expect_named(env$input, "capability")
  expect_match(env$input$capability, "^imgr_[0-9a-f]{64}$")
  expect_error(imagingResolveReference("input", env), "trusted server")
  private <- dsImaging:::.resolve_imaging_reference("input", env)
  expect_identical(private$version, 1L)
  expect_length(private$records, 3L)
  expect_equal(length(private$roster$privacy_ids), 3L)
  copied <- new.env(parent = globalenv())
  copied$input <- env$input
  expect_error(dsImaging:::.resolve_imaging_reference("input", copied), "unavailable")
  eval(quote(imagingDestroyDS("img")), env)
  expect_error(dsImaging:::.resolve_imaging_reference("input", env), "handle")
})

test_that("R fingerprints detect middle-byte changes without Python", {
  root <- withr::local_tempdir()
  withr::local_options(list(dsimaging.asset_db = file.path(root, "assets.sqlite"),
    dsimaging.python = "/missing/python"))
  images <- file.path(root, "images")
  dir.create(images)
  path <- file.path(images, "scan.nii")
  bytes <- as.raw(rep(1L, 20000L)); writeBin(bytes, path)
  seal <- strrep("a", 64)
  before <- compute_collection_fingerprints("fixture", seal, images)
  old_time <- file.info(path)$mtime
  bytes[[10000L]] <- as.raw(2L); writeBin(bytes, path); Sys.setFileTime(path, old_time)
  after <- compute_collection_fingerprints("fixture", seal, images)
  expect_identical(before$new, "scan")
  expect_identical(after$changed, "scan")
  expect_false(identical(before$fingerprints, after$fingerprints))
  expect_identical(after$content_hashes$scan, digest::digest(file = path, algo = "sha256"))
})

test_that("CSV hash indexes round-trip without the Parquet adapter", {
  root <- withr::local_tempdir()
  path <- file.path(root, "index.csv")
  rows <- data.frame(sample_id = "s1", uri = "/private/image.nii",
    content_hash = strrep("a", 64), size = 20)
  testthat::local_mocked_bindings(.imaging_read_parquet = function(...) stop("Arrow loaded"),
    .imaging_write_parquet = function(...) stop("Arrow loaded"), .package = "dsImaging")
  write_hash_index(storage_backend("file"), path, rows)
  expect_equal(read_hash_index(storage_backend("file"), path), rows)
})
