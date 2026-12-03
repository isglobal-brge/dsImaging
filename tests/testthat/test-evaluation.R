.evaluation_fixture <- function(n = 60L, dataset = "evaluation.site", offset = 0L,
                                endpoint = NULL) {
  root <- tempfile("evaluation-")
  dir.create(root)
  ids <- sprintf("case%03d", seq_len(n) + offset)
  rows <- data.frame(sample_id = ids,
    patient_id = sprintf("patient%03d", seq_len(n) + offset))
  metadata <- file.path(root, "metadata.csv")
  utils::write.csv(rows, metadata, row.names = FALSE)
  env <- new.env(parent = globalenv())
  assign_test_imaging_handle(metadata, dataset_id = dataset, env = env)
  risk_path <- file.path(root, "features.csv")
  risk <- ((seq_len(n) * 17) %% 101) / 100
  utils::write.csv(data.frame(sample_id = ids, risk_score = risk), risk_path,
    row.names = FALSE)
  db <- dsImaging:::.asset_db_connect()
  asset <- dsImaging:::.asset_register(db, dataset_id = dataset,
    kind = "embedding_table", path_or_root = risk_path, visibility = "global",
    collection_seal = strrep("a", 64),
    provenance = list(runner = "foundation_model", profile = "pai_ct_synthetic_v1",
      model_content_sha256 = strrep("d", 64), preprocessing_sha256 = strrep("e", 64),
      standin = TRUE))
  dsImaging:::.asset_db_close(db)
  outcomes <- data.frame(sample_id = ids,
    endpoint = if (is.null(endpoint)) rep(c(0, 1), length.out = n) else endpoint,
    time = seq_len(n) * 11 + 300, event = as.integer(seq_len(n) %% 3 != 0))
  list(root = root, env = env, metadata = metadata, risk_path = risk_path,
    outcomes = outcomes, asset = asset, risk = risk)
}

.evaluation_register_fixture <- function(fixture, evaluation_id = "validation", ...) {
  dsImaging:::imaging_evaluation_register("img", evaluation_id,
    fixture$asset, fixture$outcomes, owner_env = fixture$env, ...)
}

.evaluation_get <- function(fixture, metric = "auc", evaluation_id = "validation") {
  eval(call("imagingEvaluateDS", "img", evaluation_id, metric), fixture$env)
}

test_that("binary AUC and DeLong SE agree with independent pair placements", {
  score <- c(.1, .2, .2, .4, .8, .9, .9, .1, .2, .3, .7, .8, .9)
  endpoint <- c(rep(1, 7), rep(0, 6))
  pairs <- outer(score[endpoint == 1], score[endpoint == 0],
    function(x, y) as.numeric(x > y) + 0.5 * (x == y))
  expected <- c(estimate = mean(pairs), se = sqrt(
    stats::var(rowMeans(pairs)) / nrow(pairs) +
    stats::var(colMeans(pairs)) / ncol(pairs)))
  expect_equal(dsImaging:::.imaging_evaluation_auc(score, endpoint), expected,
    tolerance = 1e-14)
  expect_equal(dsImaging:::.imaging_evaluation_auc(-score, endpoint)[[1]],
    1 - expected[[1]], tolerance = 1e-14)
})

test_that("binary-only protocols need no survival outcome and cannot release survival", {
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")))
  fixture <- .evaluation_fixture()
  fixture$outcomes <- fixture$outcomes[c("sample_id", "endpoint")]
  .evaluation_register_fixture(fixture, time_col = NULL, event_col = NULL)
  expect_identical(.evaluation_get(fixture)$status, "ok")
  expect_identical(.evaluation_get(fixture, "c"), list(status = "suppressed", metric = "c"))
})

test_that("frozen per-site estimates expose only approved aggregate fields", {
  skip_if_not_installed("survival")
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")))
  fixture <- .evaluation_fixture()
  .evaluation_register_fixture(fixture, cutpoint = 0.5)
  expected_auc <- dsImaging:::.imaging_evaluation_auc(fixture$risk,
    fixture$outcomes$endpoint)
  auc <- .evaluation_get(fixture)
  expect_identical(auc$status, "ok")
  expect_equal(auc$estimate, expected_auc[[1L]])
  expect_equal(auc$se, expected_auc[[2L]])
  expect_identical(auc, .evaluation_get(fixture))
  expect_true(auc$standin)
  for (metric in c("cox_score", "cox_group", "c")) {
    result <- .evaluation_get(fixture, metric)
    expect_identical(result$status, "ok", info = metric)
    expect_true(is.finite(result$estimate), info = metric)
    expect_true(is.finite(result$se), info = metric)
    serialized <- paste(capture.output(str(result)), collapse = " ")
    expect_false(grepl("case001|patient001|risk_score|residual|n.event|n.risk", serialized))
  }
  data <- fixture$outcomes
  data$risk_score <- fixture$risk
  data$group <- as.integer(fixture$risk > .5)
  reference <- survival::coxph(survival::Surv(time, event) ~ group,
    data = data, ties = "efron", control = survival::coxph.control(timefix = FALSE))
  hr <- .evaluation_get(fixture, "cox_group")
  expect_equal(hr$log_hr, unname(stats::coef(reference)[[1]]), tolerance = 1e-12)
  expect_equal(hr$se, sqrt(unname(stats::vcov(reference)[[1]])), tolerance = 1e-12)
  reference_c <- survival::concordance(survival::Surv(time, event) ~ risk_score,
    data = data, reverse = TRUE, timewt = "n", timefix = FALSE)
  concordance <- .evaluation_get(fixture, "c")
  expect_equal(concordance$estimate, reference_c$concordance, tolerance = 1e-12)
  expect_equal(concordance$se, sqrt(reference_c$var), tolerance = 1e-12)
})

test_that("Harrell definition fixes direction, score ties and event-censor time ties", {
  skip_if_not_installed("survival")
  data <- data.frame(time = c(1, 1, 2, 2, 3, 5), event = c(1, 0, 1, 1, 0, 1),
    risk_score = c(.8, .8, .7, .2, .4, .1))
  numerator <- denominator <- 0
  for (i in seq_len(nrow(data))) for (j in seq_len(nrow(data))) {
    comparable <- data$event[i] == 1 && (data$time[i] < data$time[j] ||
      (data$time[i] == data$time[j] && data$event[j] == 0))
    if (comparable) {
      denominator <- denominator + 1
      numerator <- numerator + as.numeric(data$risk_score[i] > data$risk_score[j]) +
        0.5 * (data$risk_score[i] == data$risk_score[j])
    }
  }
  reference <- survival::concordance(survival::Surv(time, event) ~ risk_score,
    data = data, reverse = TRUE, timewt = "n", timefix = FALSE)
  expect_equal(reference$concordance, numerator / denominator)
  expect_equal(sum(reference$count[1:3]), denominator)
})

test_that("small cases, controls and event groups are suppressed without counts", {
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")))
  fixture <- .evaluation_fixture(endpoint = c(1, rep(0, 59)))
  fixture$outcomes$event[fixture$risk <= .5] <- 0
  .evaluation_register_fixture(fixture, cutpoint = .5)
  for (metric in c("auc", "cox_group", "cox_score", "c", "km")) {
    expect_identical(.evaluation_get(fixture, metric),
      list(status = "suppressed", metric = metric))
  }
  expect_error(.evaluation_get(fixture, "subset"), "Unknown approved")
})

test_that("ledger prevents changed rosters, endpoints, thresholds and new dataset aliases", {
  db_path <- tempfile(fileext = ".sqlite")
  withr::local_options(list(dsimaging.asset_db = db_path))
  fixture <- .evaluation_fixture()
  .evaluation_register_fixture(fixture)
  expect_invisible(.evaluation_register_fixture(fixture))
  expect_error(.evaluation_register_fixture(fixture, cutpoint = .6), "ledger")
  expect_error(.evaluation_register_fixture(fixture, "other"), "ledger")
  fixture$outcomes$endpoint[1] <- 1 - fixture$outcomes$endpoint[1]
  expect_error(.evaluation_register_fixture(fixture), "ledger")
  shifted <- .evaluation_fixture(offset = 1L)
  expect_error(.evaluation_register_fixture(shifted, "shifted"), "ledger")
  aliased <- .evaluation_fixture(dataset = "new.alias", offset = 1L)
  expect_error(.evaluation_register_fixture(aliased, "aliased"), "Overlapping")
  db <- dsImaging:::.asset_db_connect()
  expect_equal(DBI::dbGetQuery(db, "SELECT COUNT(*) AS n FROM imaging_evaluations")$n, 1)
  dsImaging:::.asset_db_close(db)
  # A fresh session recovers only the exact existing contract, not a reset ledger.
  second_session <- new.env(parent = globalenv())
  assign_test_imaging_handle(fixture$metadata, "evaluation.site", env = second_session)
  fixture$env <- second_session
  expect_identical(.evaluation_get(fixture)$status, "ok")
  expect_error(.evaluation_register_fixture(shifted, "shifted_again"), "ledger")
})

test_that("each release reauthorizes the source handle and immutable risk asset", {
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")))
  fixture <- .evaluation_fixture()
  .evaluation_register_fixture(fixture)
  rows <- utils::read.csv(fixture$risk_path)
  rows$risk_score[1] <- rows$risk_score[1] + .01
  utils::write.csv(rows, fixture$risk_path, row.names = FALSE)
  expect_error(.evaluation_get(fixture), "unavailable or unauthorized")
  rows$risk_score[1] <- fixture$risk[1]
  utils::write.csv(rows, fixture$risk_path, row.names = FALSE)
  expect_identical(.evaluation_get(fixture)$status, "ok")
  metadata <- utils::read.csv(fixture$metadata)
  metadata$patient_id[1] <- "changed_patient"
  utils::write.csv(metadata, fixture$metadata, row.names = FALSE)
  expect_error(.evaluation_get(fixture), "unavailable or unauthorized")
  rm("img", envir = fixture$env)
  expect_error(.evaluation_get(fixture), "unavailable or unauthorized")
})

test_that("public estimand identity uses model content rather than local bundle paths", {
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")))
  first <- .evaluation_fixture()
  .evaluation_register_fixture(first)
  first_result <- .evaluation_get(first)
  # Independent site database and patient namespace, same portable model.
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")))
  second <- .evaluation_fixture(dataset = "another.site")
  db <- dsImaging:::.asset_db_connect()
  provenance <- list(runner = "foundation_model", profile = "pai_ct_synthetic_v1",
    model_content_sha256 = strrep("d", 64), preprocessing_sha256 = strrep("e", 64),
    standin = TRUE, model_manifest_sha256 = strrep("9", 64),
    local_bundle_path = "/private/site2/bundles")
  DBI::dbExecute(db, "UPDATE assets SET provenance_json = ? WHERE asset_id = ?",
    params = list(as.character(jsonlite::toJSON(provenance, auto_unbox = TRUE)), second$asset))
  dsImaging:::.asset_db_close(db)
  .evaluation_register_fixture(second)
  second_result <- .evaluation_get(second)
  expect_identical(first_result$estimand_id, second_result$estimand_id)
  expect_false(any(grepl("/private/|model_manifest", unlist(second_result))))
})

test_that("Pai eligibility freezes notebook 730-day boundary for all estimands", {
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")))
  fixture <- .evaluation_fixture()
  fixture$outcomes$time[1:4] <- c(729, 730, 729, 730)
  fixture$outcomes$event[1:4] <- c(0, 0, 1, 1)
  .evaluation_register_fixture(fixture, eligibility = "pai_730d")
  authorized <- dsImaging:::.authorized_imaging_dataset("img", owner_env = fixture$env)
  entry <- dsImaging:::.imaging_evaluation_resolve(authorized, "validation")
  expect_identical(entry$data$eligible[1:4], c(FALSE, TRUE, TRUE, TRUE))
  expect_equal(entry$data$endpoint[1:4], c(1, 0, 1, 0))
  selected <- entry$data[entry$data$eligible, ]
  expected <- dsImaging:::.imaging_evaluation_auc(selected$risk_score, selected$endpoint)
  result <- .evaluation_get(fixture)
  if (sum(selected$endpoint == 1) >= 10 && sum(selected$endpoint == 0) >= 10) {
    expect_equal(result$estimate, expected[[1]])
  } else expect_identical(result$status, "suppressed")
})

test_that("KM emits only rounded survival on the fixed grid and gates each interval", {
  skip_if_not_installed("survival")
  per_group <- data.frame(time = c(rep(100, 5), rep(300, 5), rep(900, 20)),
    event = c(rep(1, 10), rep(0, 20)))
  data <- rbind(transform(per_group, group = 0), transform(per_group, group = 1))
  policy <- dsImaging:::.imaging_evaluation_policy()
  result <- dsImaging:::.imaging_evaluation_km(data, c(200, 400), policy)
  expect_named(result, c("summary", "probability_step", "scale"))
  expect_named(result$summary, c("time", "survival_low", "survival_high"))
  expect_equal(result$summary$survival_low, c(.85, .65))
  expect_equal(result$summary$survival_high, c(.85, .65))
  data$time[1] <- 10
  expect_error(dsImaging:::.imaging_evaluation_km(data, c(20, 200), policy), "unavailable")
  expect_error(dsImaging:::.imaging_evaluation_km(data, c(200, 950), policy), "unavailable")
})

test_that("evaluation gates honor tightened node floors without trust-profile exemptions", {
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite"),
    dsimaging.privacy_profile = "sandbox_open"))
  fixture <- .evaluation_fixture()
  .evaluation_register_fixture(fixture)
  expect_identical(.evaluation_get(fixture)$status, "ok")
  withr::local_options(list(dsimaging.nfilter.subset = 31L))
  expect_identical(.evaluation_get(fixture)$status, "suppressed")
})
