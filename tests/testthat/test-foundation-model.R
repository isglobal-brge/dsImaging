test_that("foundation stand-in exercises crop, minimisation, head and bundle rejection", {
  python <- unname(Sys.which("python3"))
  skip_if(!nzchar(python), "Python 3 is required")
  script <- test_path("fixtures", "foundation_model.py")
  result <- processx::run(python, c(script,
    system.file("python", package = "dsImaging")), error_on_status = FALSE,
    timeout = 60000L, env = c(PYTHONDONTWRITEBYTECODE = "1"))
  expect_equal(result$status, 0L, info = result$stderr)
})

test_that("foundation profiles are immutable and research is the server default", {
  profile <- dsImaging:::.foundation_profile()
  expect_identical(profile$profile, "pai_ct_research_sitk_v1")
  expect_match(profile$preprocessing_sha256, "^[a-f0-9]{64}$")
  expect_error(dsImaging:::.foundation_profile("latest"), "Unknown")
  expect_false(identical(profile$preprocessing_sha256,
    dsImaging:::.foundation_profile("pai_ct_current_1f1c0c8")$preprocessing_sha256))
  expect_identical(dsImaging:::.foundation_profile("pai_ct_historical_a21")$preprocessing_sha256,
    "7a494730e1dc7263efb34d7e0bab53fc283dad8790f888a36e1ea53dc2ee54d1")
})

test_that("foundation capability supports only an explicitly prepared stand-in", {
  root <- withr::local_tempdir()
  withr::local_options(list(dsimaging.analysis.home = root))
  testthat::local_mocked_bindings(.imaging_capability_receipt = function(...) list(
    python = unname(Sys.which("python3")), validated = TRUE, variant = "synthetic"),
    .package = "dsImaging")
  runner <- dsImaging:::.foundation_runner()
  expect_identical(runner$inputs$patches$kind, "foundation_patches")
  expect_identical(runner$params$profile$enum, "pai_ct_synthetic_v1")
  expect_identical(runner$outputs$features$schema, "pai_foundation_features_v1")
})

test_that("foundation publisher rejects partial rosters, altered heads and nonfinite scores", {
  root <- withr::local_tempdir()
  tokens <- c(strrep("a", 32), strrep("b", 32))
  document <- list(profile = "pai_ct_synthetic_v1",
    preprocessing_sha256 = dsImaging:::.foundation_profile("pai_ct_synthetic_v1")$preprocessing_sha256,
    model_content_sha256 = dsImaging:::.foundation_profile("pai_ct_synthetic_v1")$model_content_sha256,
    model_manifest_sha256 = "synthetic-no-clinical-model", standin = TRUE,
    tokens = as.list(tokens), sample_ids = list("private_case_a", "private_case_b"))
  testthat::local_mocked_bindings(.foundation_context = function(...) document,
    .package = "dsImaging")
  features <- data.frame(sample_id = tokens,
    as.data.frame(matrix(0.5, 2, 4096)), risk_score = c(0.3, 0.8), risk_group = c(0, 1))
  names(features)[2:4097] <- sprintf("feature_%04d", seq_len(4096))
  summary <- c(document[c("profile", "preprocessing_sha256", "model_manifest_sha256", "model_content_sha256", "standin")],
    list(schema_version = 1L, n_features = 4096L, n_cases = 2L, feature_order = "feature_0001..feature_4096",
      risk_definition = "1 - Pr(class 1: survival)", risk_threshold = 0.460321433153684))
  outputs <- function(data = features, provenance = summary) {
    utils::write.csv(data, file.path(root, "features.csv"), row.names = FALSE)
    jsonlite::write_json(provenance, file.path(root, "foundation_summary.json"), auto_unbox = TRUE, digits = NA)
    lapply(stats::setNames(c("features.csv", "foundation_summary.json"), c("features", "provenance")),
      function(file) list(path = file.path(root, file),
        sha256 = digest::digest(file = file.path(root, file), algo = "sha256")))
  }
  result <- dsImaging:::.foundation_read_validated(list(), outputs())
  expect_identical(result$data$sample_id, c("private_case_a", "private_case_b"))
  expect_error(dsImaging:::.foundation_read_validated(list(), outputs(features[1, ])), "every admitted")
  forged <- summary
  forged$model_manifest_sha256 <- strrep("f", 64)
  expect_error(dsImaging:::.foundation_read_validated(list(), outputs(provenance = forged)), "provenance")
  features$risk_score[[1]] <- Inf
  expect_error(dsImaging:::.foundation_read_validated(list(), outputs()), "finite")
})
