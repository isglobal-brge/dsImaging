test_that("assignment selects patients deterministically and keeps linkage with wide embeddings", {
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")))
  metadata <- tempfile(fileext=".csv")
  ids <- c("z", "a", "b", "c")
  utils::write.csv(data.frame(sample_id=ids, patient_id=c("p1","p1","p2","p3")), metadata, row.names=FALSE)
  assign_test_imaging_handle(metadata)
  features <- data.frame(sample_id=ids, risk_score=c(.8,.2,.4,.6))
  for (j in 1:4096) features[[sprintf("feature_%04d", j)]] <- j+c(8,2,4,6)
  path <- tempfile(fileext=".csv")
  utils::write.csv(features, path, row.names=FALSE)
  db <- dsImaging:::.asset_db_connect()
  on.exit(dsImaging:::.asset_db_close(db), add=TRUE)
  asset <- dsImaging:::.asset_register(db, "lung", "embedding_table", path,
    visibility="global", collection_seal=strrep("a",64))
  first <- imagingLoadAssetDS("img", asset)
  expect_identical(class(first), "data.frame")
  expect_equal(dim(first), c(3,4099))
  expect_equal(first$sample_id, c("a","b","c"))
  expect_equal(first$risk_score, c(.2,.4,.6))
  selected <- imagingLoadAssetDS("img", asset, columns="risk_score")
  expect_named(selected, c("patient_id","risk_score"))
  mean <- imagingLoadAssetDS("img", asset, scans="mean")
  expect_equal(mean$risk_score, c(.5,.4,.6))
  expect_equal(mean$feature_4096, 4096+c(5,4,6))
  expect_false("sample_id" %in% names(mean))
  expect_error(imagingLoadAssetDS("img", asset, scans="error"), "several scans")
})

test_that("small cohorts assign privately while metadata gates use dsBase defaults", {
  withr::local_options(list(dsimaging.asset_db=tempfile(fileext=".sqlite"), nfilter.subset=NULL,
    default.nfilter.subset=NULL, nfilter.tab=NULL, default.nfilter.tab=NULL))
  metadata <- tempfile(fileext=".csv")
  utils::write.csv(data.frame(sample_id="scan", patient_id="patient"), metadata, row.names=FALSE)
  assign_test_imaging_handle(metadata)
  path <- tempfile(fileext=".csv")
  utils::write.csv(data.frame(sample_id="scan", dice=1), path, row.names=FALSE)
  db <- dsImaging:::.asset_db_connect()
  on.exit(dsImaging:::.asset_db_close(db), add=TRUE)
  asset <- dsImaging:::.asset_register(db, "lung", "qc_table", path, visibility="global", collection_seal=strrep("a",64))
  expect_equal(imagingLoadAssetDS("img", asset)$dice, 1)
  expect_true(is.na(imagingMetadataDS("img")$n_privacy_units))
})

test_that("prepared capability identity needs no manual dsHPC runtime revision", {
  testthat::local_mocked_bindings(.ensure_imaging_compute=function() NULL,
    .imaging_capability_identity=function(...) strrep("a",64), .package="dsImaging")
  testthat::local_mocked_bindings(hpcRuntimeIdentityInternal=function(...)
    stop("Immutable dsHPC runtime revision is not configured.",call.=FALSE), .package="dsHPC")
  expect_match(dsImaging:::.imaging_runtime_identity(), "^[0-9a-f]{64}$")
})

test_that("segmentation metrics match analytic binary-mask distances", {
  python <- Sys.getenv("DSIMAGING_TEST_PYTHON", Sys.which("python3"))
  deps <- processx::run(python, c("-c", "import numpy,SimpleITK"), error_on_status=FALSE)
  skip_if(deps$status != 0, "Prepared radiomics runtime is unavailable")
  result <- processx::run(python, c(test_path("fixtures", "segmentation_metrics.py"),
    system.file("python", package="dsImaging")), error_on_status=FALSE)
  expect_equal(result$status, 0L, info=result$stderr)
})

test_that("labelled agreement accepts independent labels and validates semantics", {
  config <- list(image_asset = "images", mask_asset = "prediction", reference_mask_asset = "reference",
    label_map = list(left = list(prediction = c(2L, 3L), reference = 7L)),
    absent_reference = "missing", hd95 = "max_directed", aggregate = "complete")
  actual <- dsImaging:::.imaging_runner_config("imaging_qc_metrics", config)
  expect_equal(jsonlite::fromJSON(actual$label_map)$left$prediction, c(2, 3))
  expect_equal(actual$hd95, "max_directed")
  invalid <- config
  invalid$label_map$left$reference <- 1.5
  expect_error(dsImaging:::.imaging_runner_config("imaging_qc_metrics", invalid), "integers")
  invalid <- config
  invalid$label_map <- list("left/../../file" = list(prediction = 1, reference = 2))
  expect_error(dsImaging:::.imaging_runner_config("imaging_qc_metrics", invalid), "column names")
  invalid <- config
  invalid$hd95 <- "unspecified"
  expect_error(dsImaging:::.imaging_runner_config("imaging_qc_metrics", invalid))
})
