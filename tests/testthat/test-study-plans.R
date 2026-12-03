plan_request <- function(operation = "segmentation") list(handle = "img", operation = operation,
  segmenter = list(provider = "ct_lung_threshold", min_voxels = 1L), image_asset = "images")

local_plan_readiness <- function(.env = parent.frame()) {
  state <- new.env(parent = emptyenv())
  state$ready <- TRUE
  state$inputs <- TRUE
  state$model <- strrep("a", 64)
  local_mocked_bindings(
    .imaging_capability_status = function(id) list(configured = TRUE, installed = TRUE,
      validated = TRUE, enabled = state$ready, model_ready = TRUE, ready = state$ready,
      reason_code = if (state$ready) "ready" else "disabled", runtime_fingerprint = strrep("b", 64)),
    .imaging_capability_receipt = function(id) list(variant = "synthetic", model = list(manifest_sha256 = state$model)),
    .imaging_plan_model_identity = function(id) state$model,
    .imaging_require_segmenter = function(...) TRUE,
    .imaging_worker_manifest = function(...) { if (!state$inputs) stop("/private/patient"); list() },
    .imaging_worker_collection_map = function(...) list(),
    .foundation_inputs = function(...) { if (!state$inputs) stop("private seed"); list() },
    .package = "dsImaging", .env = .env)
  state
}

test_that("segmentation and foundation preflight report readiness without executing compute", {
  state <- local_plan_readiness()
  for (operation in c("segmentation", "foundation_model")) {
    req <- plan_request(operation)
    if (operation == "foundation_model") req$profile <- "pai_ct_synthetic_v1"
    ready <- dsImaging:::.imaging_check_other_plan(req, list())
    expect_true(ready$ready)
    expect_match(ready$effective_settings_fingerprint, "^[a-f0-9]{64}$")
    expect_match(ready$runtime_fingerprint, "^[a-f0-9]{64}$")
    state$ready <- FALSE
    expect_identical(dsImaging:::.imaging_check_other_plan(req, list())$reason_code, "disabled")
    state$ready <- TRUE; state$inputs <- FALSE
    result <- dsImaging:::.imaging_check_other_plan(req, list())
    expect_false(result$ready)
    expect_identical(result$reason_code, "input_unavailable")
    expect_false(any(grepl("private|patient|seed", unlist(result))))
    state$inputs <- TRUE
  }
})

test_that("identical model content agrees across different installation metadata", {
  root <- withr::local_tempdir()
  path <- file.path(root, "manifest.json")
  local_mocked_bindings(.imaging_capability_receipt = function(id)
    list(model = list(manifest_path = path)), .package = "dsImaging")
  manifest <- list(provider = "fmcib", task = "pai-ct-v1", upstream_version = "0.0.1a21",
    download_date = "2026-01-01", source_url = "file:///private/mirror-a",
    runtime = list(encoder = "encoder.bin", head = "head.bin", survival_class = 1L),
    files = list(list(path = "encoder.bin", size = 10L, sha256 = strrep("a", 64),
      url = "file:///private/mirror-a/encoder.bin"),
      list(path = "head.bin", size = 2L, sha256 = strrep("b", 64))))
  fingerprint <- function() {
    jsonlite::write_json(manifest, path, auto_unbox = TRUE)
    dsImaging:::.imaging_other_plan(list(operation = "foundation_model",
      profile = "pai_ct_research_sitk_v1"))$effective_settings_fingerprint
  }
  original <- fingerprint()
  manifest$download_date <- "2026-12-03"
  manifest$source_url <- "https://mirror-b.example/model"
  manifest$files[[1L]]$url <- "https://mirror-b.example/encoder.bin"
  manifest$files <- rev(manifest$files)
  expect_identical(fingerprint(), original)
  manifest$files[[1L]]$sha256 <- strrep("c", 64)
  expect_false(identical(fingerprint(), original))
  manifest$files[[1L]]$sha256 <- strrep("b", 64)
  expect_identical(fingerprint(), original)
  manifest$runtime$survival_class <- 0L
  expect_false(identical(fingerprint(), original))
})

test_that("plan fingerprints cover normalized settings and model pins and are enforced at submission", {
  state <- local_plan_readiness()
  req <- plan_request()
  plan <- dsImaging:::.imaging_other_plan(req)
  req$expected_effective_settings_fingerprint <- plan$effective_settings_fingerprint
  expect_identical(dsImaging:::.imaging_enforce_plan(req, "segmentation"), plan)
  req$segmenter$threshold <- -320
  expect_identical(dsImaging:::.imaging_other_plan(req)$effective_settings_fingerprint,
    plan$effective_settings_fingerprint)
  req$segmenter$threshold <- -300
  expect_error(dsImaging:::.imaging_enforce_plan(req, "segmentation"), "changed after plan check")
  req$segmenter$threshold <- -320; state$model <- strrep("f", 64)
  expect_error(dsImaging:::.imaging_enforce_plan(req, "segmentation"), "changed after plan check")
  req <- list(operation = "foundation_model", profile = "pai_ct_synthetic_v1")
  req$expected_effective_settings_fingerprint <- dsImaging:::.imaging_other_plan(req)$effective_settings_fingerprint
  req$profile <- "pai_ct_research_sitk_v1"
  expect_error(dsImaging:::.imaging_enforce_plan(req, "foundation_model"), "changed after plan check")
})

test_that("new plan checks require collection authorization and reject unexpected fields", {
  authorized <- FALSE
  local_mocked_bindings(.authorized_imaging_dataset = function(...) {
    authorized <<- TRUE; stop("Unauthorized")
  }, .package = "dsImaging")
  for (operation in c("foundation_model", "segmentation")) {
    req <- plan_request(operation)
    encoded <- dsImaging:::.dsr_encode(req)
    expect_error(imagingPlanCheckDS(encoded), "Unauthorized")
    expect_true(authorized)
    req$private_path <- "/private/image"
    encoded <- dsImaging:::.dsr_encode(req)
    expect_error(imagingPlanCheckDS(encoded), "unsupported|unknown|Unsupported|Unknown")
  }
})

test_that("plan receipts recover only against the authorized collection and preserve sealed fingerprints", {
  root <- withr::local_tempdir()
  withr::local_options(list(dsimaging.analysis.home = root))
  tracking <- "trk_11111111-2222-4333-8444-555555555555"
  seal <- strrep("c", 64)
  local_mocked_bindings(
    .authorized_imaging_dataset = function(...) list(collection_seal = seal),
    .imaging_authorized_collection_seal = function(x) x$collection_seal,
    .package = "dsImaging")
  local_mocked_bindings(hpcTrackingStatusInternal = function(id)
    list(tracking_id = id, is_done = FALSE, state = "running"), .package = "dsHPC")
  session <- new.env(parent = emptyenv())
  plan <- list(operation = "foundation_model", profile = "pai_ct_synthetic_v1",
    effective_settings_fingerprint = strrep("a", 64))
  workflow <- list(action = "job", dataset_id = "study", collection_seal = seal,
    tracking_id = tracking, output_asset_kind = "embedding_table", derivation_hash = strrep("d", 64),
    job = list(secret = "never-save-credentials"))
  reference <- dsImaging:::.register_imaging_workflow(workflow, session)
  dsImaging:::.imaging_seal_plan_workflow(reference, plan, strrep("b", 64), session)
  record <- dsImaging:::.imaging_plan_record_path(tracking)
  expect_false(any(grepl("secret|credentials", readLines(record))))
  fresh <- new.env(parent = emptyenv())
  fresh$run <- dsImaging:::.imaging_recover_tracking_workflow(tracking, "img", fresh)
  recovered <- dsImaging:::.resolve_imaging_workflow("run", fresh)
  expect_identical(recovered$action, "tracking")
  result <- dsImaging:::.imaging_workflow_fingerprints("run", list(state = "RUNNING", is_done = FALSE), fresh)
  expect_identical(result$effective_settings_fingerprint, plan$effective_settings_fingerprint)
  expect_identical(result$runtime_fingerprint, strrep("b", 64))
  seal <- strrep("e", 64)
  expect_error(dsImaging:::.imaging_recover_tracking_workflow(tracking, "img", fresh), "unavailable")
})

test_that("radiomics plans route derived mask aliases through the sealed asset workflow", {
  request <- list(handle = "img", segmenter = list(provider = "existing_mask_asset", mask_asset = "predicted"),
    profile = list(name = "demo_ct_firstorder_v1"), expected_effective_settings_fingerprint = strrep("a", 64))
  received <- NULL
  local_mocked_bindings(
    .imaging_authorized_request = function(req, owner_env) list(request = req,
      authorized = list(dataset_id = "study", manifest = list(assets = list(masks = list())))),
    .imaging_process_radiomics_asset = function(request, owner_env) { received <<- request; "workflow" },
    .package = "dsImaging")
  encoded <- dsImaging:::.dsr_encode(request)
  expect_identical(imagingProcessRadiomicsCollectionDS(encoded), "workflow")
  expect_identical(received$mask_asset, "predicted")
  expect_identical(received$expected_effective_settings_fingerprint,
    request$expected_effective_settings_fingerprint)
  expect_identical(received$handle, "img")
})

test_that("segmentation can reference a previously derived mask alias", {
  asset <- paste0("asset_", strrep("f", 32))
  selected <- NULL
  local_mocked_bindings(
    .imaging_authorized_request = function(req, owner_env) list(request = req, authorized = list(dataset_id = "study")),
    .imaging_authorized_collection_seal = function(...) strrep("c", 64),
    .imaging_worker_manifest = function(...) list(assets = list(predicted = list(
      .dsimaging_asset_identity = list(asset_id = asset)))),
    .imaging_source_asset_handle = function(asset_name, ...) { selected <<- asset_name; "reference" },
    .imaging_seal_plan_workflow = function(reference, ...) reference,
    .package = "dsImaging")
  request <- dsImaging:::.dsr_encode(list(handle = "img",
    segmenter = list(provider = "existing_mask_asset", mask_asset = "predicted")))
  expect_identical(imagingProcessSegmentationCollectionDS(request), "reference")
  expect_identical(selected, asset)
})
