test_that("direct radiomics publication seals hashes and projects only safe fields", {
  root <- withr::local_tempdir()
  settings_path <- file.path(root, "private-settings.json")
  writeLines("{}", settings_path, useBytes = TRUE)
  settings_hash <- digest::digest(file = settings_path, algo = "sha256")
  runtime_hash <- strrep("b", 64)
  output <- file.path(root, "output")
  dir.create(output)
  write_summary <- function(hash) jsonlite::write_json(list(
    effective_settings_hash = hash, n_samples = 3L,
    private_marker = "PRIVATE_RUNNER_DETAIL"),
    file.path(output, "extraction_summary.json"), auto_unbox = TRUE)
  write_summary(settings_hash)
  step <- list(dataset_id = "lung", asset_name = "radiomics",
    asset_type = "feature_table", runner = "pyradiomics_extract",
    derivation_hash = strrep("c", 64), runtime_identity = runtime_hash,
    config = list(settings_file = settings_path,
      settings_sha256 = settings_hash, worker_context = "PRIVATE_CONTEXT"))
  saved_provenance <- NULL
  asset_id <- paste0("asset_", strrep("d", 32))
  action <- "job"
  testthat::local_mocked_bindings(
    .imaging_publisher_scope = function(...) list(
      owner_id = "private-owner", visibility = "global"),
    .assert_publishable_imaging_feature_asset = function(...) strrep("e", 64),
    register_derived_asset = function(..., provenance) {
      saved_provenance <<- provenance
      asset_id
    },
    .resolve_imaging_workflow = function(...) list(
      action = action, asset_id = asset_id),
    .asset_db_connect = function(...) NULL,
    .asset_db_close = function(...) invisible(NULL),
    .asset_get = function(...) list(provenance_json = as.character(
      jsonlite::toJSON(saved_provenance, auto_unbox = TRUE))),
    .package = "dsImaging")

  published <- dsImaging:::.radiomics_publisher("private-job", step, output, NULL)
  expect_identical(published$asset_id, asset_id)
  expect_identical(saved_provenance$effective_settings_hash, settings_hash)
  expect_identical(saved_provenance$runtime_identity, runtime_hash)
  result <- list(state = "PUBLISHED", is_done = TRUE, asset_id = asset_id)
  expected <- c(result, list(effective_settings_fingerprint = settings_hash,
    runtime_fingerprint = runtime_hash))
  for (kind in c("job", "reuse_asset")) {
    action <- kind
    public <- dsImaging:::.imaging_workflow_fingerprints("run", result, new.env())
    expect_identical(public, expected, info = kind)
    expect_false(grepl("PRIVATE|private-settings|private-owner|private-job",
      jsonlite::toJSON(public, auto_unbox = TRUE)), info = kind)
  }

  write_summary(strrep("f", 64))
  saved_provenance <- NULL
  expect_error(dsImaging:::.radiomics_publisher("job", step, output, NULL),
    "does not match the effective settings snapshot", fixed = TRUE)
  expect_null(saved_provenance)
  write_summary(settings_hash)
  step$runtime_identity <- "PRIVATE_RUNTIME_PATH"
  expect_error(dsImaging:::.radiomics_publisher("job", step, output, NULL),
    "no valid runtime identity", fixed = TRUE)
  expect_null(saved_provenance)
})
