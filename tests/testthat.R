library(testthat)
library(dsImaging)

# Isolate installation state from the host running R CMD check.
withr::with_options(list(
  dsimaging.analysis.home = tempfile("imaging-test-"),
  dsimaging.data_dir = tempfile("imaging-data-"),
  dshpc.home = tempfile("hpc-test-")
), test_check("dsImaging"))
