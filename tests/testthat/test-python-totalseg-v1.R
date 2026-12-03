test_that("historical TotalSegmentator cannot mix versions, resolutions or missing model parts", {
  python <- Sys.which("python3")
  skip_if(!nzchar(python), "python3 is unavailable")
  result <- processx::run(python, c(testthat::test_path("fixtures", "totalseg_v1.py"),
    system.file("python", package = "dsImaging")), error_on_status = FALSE)
  expect_equal(result$status, 0L, info = paste(result$stderr, result$stdout))
  if (result$status == 0L) {
    result <- jsonlite::fromJSON(result$stdout)
    expect_identical(result$v1_required_files, 15L)
    expect_identical(result$negative_cases, 6L)
    expect_true(result$v2_closure_unchanged)
  }
})

test_that("historical runner preserves native geometry and verified immutable model files", {
  python <- Sys.getenv("DSIMAGING_TEST_PYTHON", Sys.which("python3"))
  skip_if(!nzchar(python), "Python is unavailable")
  dependencies <- processx::run(python, c("-c", "import numpy, nibabel"),
    error_on_status = FALSE)
  skip_if(dependencies$status != 0L, "NIfTI fixture dependencies are unavailable")
  result <- processx::run(python, c(testthat::test_path("fixtures", "totalseg_v1_runner.py"),
    system.file("python", package = "dsImaging")), error_on_status = FALSE)
  expect_equal(result$status, 0L, info = paste(result$stderr, result$stdout))
})
