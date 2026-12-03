local_publication_generation <- function(.env = parent.frame()) {
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")), .local_envir = .env)
  gen <- claim_or_reuse_generation("study", "radiomics_collection", "race",
    owner_id = "test", expected_n = 1L)$generation_id
  record_item_status(gen, "sample", "running", job_token = strrep("a", 32))
  gen
}

test_that("collection completion waits for every execution, including cloning", {
  gen <- local_publication_generation()
  complete_item_atomic(gen, "sample", "completed", artifact_relpath = "private.csv")
  active <- data.frame(state = "RUNNING")
  local_mocked_bindings(
    .sync_generation_jobs = function(...) NULL,
    .requeue_orphan_running_items = function(...) 0L,
    requeue_stale_claimed_items = function(...) 0L,
    .requeue_invalid_completed_items = function(...) 0L,
    .package = "dsImaging")
  local_mocked_bindings(query_jobs_by_tag = function(tag_pattern, states) {
    expect_setequal(states, c("PENDING", "RUNNING", "CLONING"))
    active
  }, .package = "dsHPC")
  for (state in c("PENDING", "RUNNING", "CLONING")) {
    active$state <- state
    observed <- dsImaging:::.imaging_radiomics_collection_status(gen)
    expect_equal(observed$completed, 1L)
    expect_false(observed$is_done)
    expect_error(dsImaging:::.imaging_radiomics_publish_collection(gen, "study"),
      "Collection execution is still active")
    expect_true(is.na(get_generation(gen)$published_asset_id))
  }
  active <- active[FALSE, , drop = FALSE]
  expect_true(dsImaging:::.imaging_radiomics_collection_status(gen)$is_done)
  local_mocked_bindings(query_jobs_by_tag = function(...) stop("queue unavailable"), .package = "dsHPC")
  expect_error(dsImaging:::.imaging_radiomics_collection_status(gen), "queue unavailable")
})

test_that("skipped collection items terminate with failure rather than publication", {
  sealed <- FALSE
  local_mocked_bindings(
    .resolve_imaging_workflow_context = function(...) list(workflow = list(
      action = "running", generation_id = "gen", tracking_id = NULL)),
    .imaging_radiomics_collection_status = function(...) list(
      state = "RUNNING", is_done = TRUE, failed = 0L, skipped = 1L),
    .imaging_generation_tracking_id = function(...) NULL,
    .imaging_tracking_finish_generation = function(generation_id, success) {
      expect_false(success)
      sealed <<- TRUE
    },
    get_generation = function(...) list(published_asset_id = NA_character_),
    .package = "dsImaging")
  result <- dsImaging:::.imaging_collection_status("run", new.env())
  expect_identical(result, list(state = "FAILED", is_done = TRUE))
  expect_true(sealed)
})

test_that("stale active-job reads and late submit ACKs preserve completed items", {
  gen <- local_publication_generation()
  local_mocked_bindings(query_jobs_by_tag = function(...) {
    # The publisher commits after sync read running items but before it writes.
    complete_item_atomic(gen, "sample", "completed", artifact_relpath = "private.csv", checksum = "sealed")
    data.frame(tags = paste("per_image", "study", strrep("a", 32), gen, sep = ","))
  }, .package = "dsHPC")
  dsImaging:::.sync_active_jobs(gen)
  record_item_status(gen, "sample", "running", job_token = strrep("a", 32))
  item <- get_generation_items(gen)
  expect_identical(item$status, "completed")
  expect_identical(item$artifact_relpath, "private.csv")
  expect_identical(item$checksum, "sealed")
  expect_equal(get_generation(gen)$completed_n, 1L)
  # Explicit invalid-artifact recovery can still request recomputation.
  record_item_status(gen, "sample", "pending")
  expect_identical(get_generation_items(gen)$status, "pending")
})

test_that("a worker finishing during orphan detection does not lose its artifact", {
  gen <- local_publication_generation()
  local_mocked_bindings(query_jobs_by_tag = function(...) {
    complete_item_atomic(gen, "sample", "completed", artifact_relpath = "private.csv")
    data.frame()
  }, .package = "dsHPC")
  expect_equal(dsImaging:::.requeue_orphan_running_items(gen), 0L)
  expect_identical(get_generation_items(gen)$status, "completed")
  expect_identical(get_generation_items(gen)$artifact_relpath, "private.csv")
})
