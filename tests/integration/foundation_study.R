# Rscript tests/integration/foundation_study.R trusted|confidential RUN_DIR
# Uses ONLY synthetic CT and a fixed stand-in network, never Pai's real weights.
# Delegation uses a test supervisor: SIMULATED / NO HARDWARE CONFIDENTIALITY.
suppressPackageStartupMessages({library(DSI); library(DSLite); library(resourcer)
  library(dsHPC); library(dsImaging); library(dsImagingClient)})
args <- commandArgs(TRUE)
mode <- match.arg(args[1], c("trusted", "confidential"))
state <- normalizePath(args[2], mustWork = FALSE)
scripts <- normalizePath("tests/integration")
source(file.path(scripts, "helpers.R"))
source(file.path(scripts, "analyst_workflows.R"))
dir.create(state, recursive = TRUE, showWarnings = FALSE)
if (length(list.files(state))) stop("Use a fresh integration run directory.")
invisible(processx::run(integration_python(), c(file.path(scripts, "make_fixture.py"),
  file.path(state, "data"), "--kind", "foundation"), timeout = 30))
servers <- conns <- list()
for (site in c("site_a", "site_b")) {
  server <- integration_site(file.path(state, site),
    file.path(state, "data", site, "manifest.yaml"), site, mode, scripts)
  server$scope(function() prepare("foundation-model", variant = "synthetic",
                                  python = integration_python(), enable = TRUE))
  assign(paste0("foundation_", site), server, envir = .GlobalEnv)
  servers[[site]] <- server
  conns[[site]] <- DSI::dsConnect(DSLite::DSLite(), name = site,
    url = paste0("foundation_", site))
}
tryCatch({
  run <- foundation_submit(conns)
  result <- integration_wait(servers, function() foundation_status(conns, run))
  stopifnot(all(vapply(result, function(x) identical(x$state, "PUBLISHED"), logical(1))))
  private_reference <- list()
  for (site in names(servers)) {
    server <- servers[[site]]
    server$scope(function() {
      session <- server$getSession(server$getSessionIds()[1])
      authorized <- dsImaging:::.authorized_imaging_dataset("img", owner_env = session)
      risk <- dsImaging:::.imaging_evaluation_risk(authorized, result[[site]]$asset_id)
      index <- seq_along(risk$sample_id)
      offset <- match(site, names(servers)) - 1L
      outcomes <- data.frame(sample_id = risk$sample_id,
        endpoint = as.integer((index + offset) %% 2L == 0L),
        time = 400 + ((index * (83 + offset * 10)) %% 1400),
        event = as.integer(index %% 5L != 0L))
      imaging_evaluation_register("img", "synthetic_validation", result[[site]]$asset_id,
        outcomes, time_grid = 365, protocol_id = "synthetic_ct_demo", owner_env = session)
      changed <- outcomes
      changed$endpoint[1] <- 1 - changed$endpoint[1]
      denied <- try(imaging_evaluation_register("img", "shifted_protocol",
        result[[site]]$asset_id, changed, time_grid = 365,
        protocol_id = "synthetic_ct_demo", owner_env = session), silent = TRUE)
      stopifnot(inherits(denied, "try-error"))
      # Independent central placements are retained in the test controller only.
      pair <- outer(risk$score[outcomes$endpoint == 1], risk$score[outcomes$endpoint == 0], "-")
      private_reference[[site]] <<- list(auc = mean((pair > 0) + .5 * (pair == 0)))
    })
  }
  evaluation <- foundation_evaluate(conns)
  estimates <- evaluation$estimates
  for (site in names(servers)) stopifnot(isTRUE(all.equal(estimates$auc[[site]]$estimate,
    private_reference[[site]]$auc, tolerance = 1e-12)))
  meta <- evaluation$meta_analysis
  counts <- integration_acceptance_counts(servers)
  stopifnot(all(counts == 1L))
  observations <- dsHPCClient::ds.hpc.outputs(conns, run$tracking_id)
  # A reconnect must reauthorize the Resource before using the persisted protocol.
  for (connection in conns) DSI::dsDisconnect(connection)
  for (site in names(conns)) conns[[site]] <- DSI::dsConnect(DSLite::DSLite(), name = site,
    url = paste0("foundation_", site))
  denied <- try(suppressWarnings(ds.imaging.auc(conns, "synthetic_validation")), silent = TRUE)
  stopifnot(inherits(denied, "try-error") ||
    (length(denied) == 0L && length(attr(denied, "ds_errors")) == length(conns)) ||
    any(vapply(denied, function(x) !identical(x$status, "ok"), logical(1))))
  ds.imaging.init(conns, resource = "images", symbol = "img")
  stopifnot(identical(ds.imaging.auc(conns, "synthetic_validation"), estimates$auc))
  evidence <- list(mode = mode, warning = "SIMULATED / NO HARDWARE CONFIDENTIALITY",
    model = "SYNTHETIC STAND-IN; NO CLINICAL OR REAL-WEIGHT PARITY CLAIM",
    sites = names(servers), signed_acceptances = counts, published = TRUE,
    frozen_protocol_change_rejected = TRUE, resource_reauthorization = TRUE,
    auc_matches_independent_pair_calculation = TRUE,
    shared_outputs = observations, estimates = estimates, meta_analysis = meta, pass = TRUE)
  public_text <- jsonlite::toJSON(evidence, auto_unbox = TRUE, digits = NA)
  stopifnot(!grepl("/workspace|feature_0001|_scan_|_person_|seed_lps|coordX", public_text))
  jsonlite::write_json(evidence, file.path(state, "evidence.json"), auto_unbox = TRUE,
                       pretty = TRUE, digits = 16)
  print(evidence)
}, finally = for (connection in conns) try(DSI::dsDisconnect(connection), silent = TRUE))
