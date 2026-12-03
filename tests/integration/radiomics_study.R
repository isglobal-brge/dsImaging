# Run from dsImaging source: Rscript tests/integration/radiomics_study.R MODE RUN_DIR
# MODE is trusted or confidential. Both use a separate signed test supervisor;
# confidential is SIMULATED / NO HARDWARE CONFIDENTIALITY.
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
  file.path(state, "data"), "--kind", "radiomics"), timeout = 30))
servers <- conns <- list()
for (site in c("site_a", "site_b")) {
  server <- integration_site(file.path(state, site),
    file.path(state, "data", site, "manifest.yaml"), site, mode, scripts)
  server$scope(function() prepare("radiomics-cpu", python = integration_python(), enable = TRUE))
  assign(paste0("integration_", site), server, envir = .GlobalEnv)
  servers[[site]] <- server
  conns[[site]] <- DSI::dsConnect(DSLite::DSLite(), name = site,
    url = paste0("integration_", site))
}
tryCatch({
  submitted <- radiomics_submit(conns)
  study <- submitted$study
  run <- submitted$run
  result <- integration_wait(servers, run$status)
  completed <- radiomics_complete(conns, run)
  # Administrator-only verification of the full assigned synthetic tables.
  # No test aggregate method exposes any individual features to the client.
  local_rows <- vapply(servers, function(server) {
    session <- server$getSession(server$getSessionIds()[1])
    x <- get("features", envir = session)
    stopifnot(all(is.finite(x$original_shape_Compactness2)))
    nrow(x)
  }, integer(1))
  stopifnot(all(local_rows == 4L))
  references <- run$reference()
  study$close()
  for (connection in conns) DSI::dsDisconnect(connection)
  for (site in names(conns)) conns[[site]] <- DSI::dsConnect(DSLite::DSLite(), name = site,
    url = paste0("integration_", site))
  recovered_study <- ds.imaging.open(conns, resource = "images", symbol = "img")
  recovered <- recovered_study$recover(references)
  recovered_status <- recovered$status()
  stopifnot(identical(vapply(result, `[[`, "", "asset_id"),
                      vapply(recovered_status, `[[`, "", "asset_id")))
  counts <- integration_acceptance_counts(servers)
  stopifnot(all(counts >= 4L))
  observations <- dsHPCClient::ds.hpc.outputs(conns, references$tracking_ids)
  evidence <- list(mode = mode, warning = "SIMULATED / NO HARDWARE CONFIDENTIALITY",
    sites = names(servers), signed_acceptances = counts, published = TRUE,
    analyst_api_unchanged = TRUE, reconnect_fresh_authorization = TRUE,
    shared_outputs = observations, pass = TRUE)
  jsonlite::write_json(evidence, file.path(state, "evidence.json"), auto_unbox = TRUE, pretty = TRUE)
  print(evidence)
}, finally = for (connection in conns) try(DSI::dsDisconnect(connection), silent = TRUE))
