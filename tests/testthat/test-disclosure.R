test_that("public identifiers accept only bounded non-path tokens", {
  expect_identical(dsImaging:::.safe_public_identifier("hospital-pacs"),
                   "hospital-pacs")
  expect_identical(dsImaging:::.safe_public_identifier("model_family:v1"),
                   "model_family:v1")
  for (value in c(
    "/srv/private/model", "private\\model", "s3://private/model",
    "file:private", "private value", "private\nvalue", "../private",
    paste0("a", strrep("b", 128)))) {
    expect_true(is.na(dsImaging:::.safe_public_identifier(value)))
  }
})

test_that("only standard dsBase thresholds govern imaging metadata", {
  withr::local_options(list(nfilter.subset = NULL, default.nfilter.subset = NULL,
    nfilter.tab = NULL, default.nfilter.tab = NULL,
    dsimaging.nfilter.subset = 999, dsimaging.nfilter.tab = 999,
    dsimaging.privacy_profile = "clinical_hardened"))
  expect_equal(dsImaging:::.get_nfilter_subset(), 3L)
  expect_true(is.na(safe_metadata_count(2)))
  expect_equal(safe_metadata_count(3), 3L)
  expect_equal(safe_metadata_count(5), 5L)
  expect_null(safe_metadata_distribution(c(rare = 2, common = 20)))
  expect_equal(safe_metadata_distribution(c(absent = 0, common = 3)), c(absent = 0, common = 3))
  options(nfilter.subset = 5, nfilter.tab = 4)
  expect_true(is.na(safe_metadata_count(4)))
  expect_null(safe_metadata_distribution(c(common = 3)))
  options(nfilter.subset = 2)
  expect_equal(safe_metadata_count(2), 2L)
})

test_that("malformed standard thresholds use defaults", {
  withr::local_options(list(nfilter.subset = 0, nfilter.tab = c(1,2)))
  expect_equal(dsImaging:::.get_nfilter_subset(), 3L)
  expect_equal(dsImaging:::.get_nfilter_tab(), 3L)
})
