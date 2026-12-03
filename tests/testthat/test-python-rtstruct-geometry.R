test_that("RTSTRUCT physical coordinates preserve rectangular anisotropic image geometry", {
  python <- Sys.getenv("DSIMAGING_TEST_PYTHON", Sys.which("python3"))
  skip_if(!nzchar(python), "Python is unavailable")
  dependencies <- processx::run(python, c("-c", "import cv2, numpy, SimpleITK, rt_utils"),
    error_on_status = FALSE)
  skip_if(dependencies$status != 0L, "RTSTRUCT geometry fixture dependencies are unavailable")
  result <- processx::run(python, testthat::test_path("fixtures", "rtstruct_geometry.py"),
    error_on_status = FALSE, timeout = 30,
    env = c(DSIMAGING_TEST_PYTHON_DIR = system.file("python", package = "dsImaging")))
  expect_equal(result$status, 0L, info = result$stderr)
})
