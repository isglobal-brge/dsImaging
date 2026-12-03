test_that("technical controls match declared statistics and reject inconsistent DICOM geometry", {
  python <- Sys.getenv("DSIMAGING_TEST_PYTHON", Sys.which("python3"))
  skip_if(!nzchar(python), "Python is unavailable")
  dependencies <- processx::run(python, c("-c", "import numpy, pydicom, SimpleITK"),
    error_on_status = FALSE)
  skip_if(dependencies$status != 0L, "Technical control fixture dependencies are unavailable")
  result <- processx::run(python, testthat::test_path("fixtures", "technical_controls.py"),
    error_on_status = FALSE, timeout = 30,
    env = c(DSIMAGING_TEST_CONTROLS = system.file("admin", "segmentation-eval", "technical_controls.py",
                                               package = "dsImaging")))
  expect_equal(result$status, 0L, info = paste(result$stderr, result$stdout))
})
