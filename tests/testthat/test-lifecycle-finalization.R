test_that("completed collections finalize before reporting terminal success", {
  published <- 0L
  testthat::local_mocked_bindings(
    .resolve_imaging_workflow_context = function(...) list(workflow = list(
      action = "running", generation_id = "gen", tracking_id = NULL)),
    .imaging_radiomics_collection_status = function(...) list(
      state = "RUNNING", is_done = TRUE, failed = 0L),
    .imaging_generation_tracking_id = function(...) NULL,
    .imaging_collection_publish = function(...) {
      published <<- published + 1L
      list(state = "PUBLISHED", is_done = TRUE, asset_id = paste0("asset_", strrep("a",32)))
    }, .package = "dsImaging")
  state <- dsImaging:::.imaging_collection_status("run", new.env())
  expect_identical(published, 1L)
  expect_identical(state$state, "PUBLISHED")
  expect_true(state$is_done)
})
