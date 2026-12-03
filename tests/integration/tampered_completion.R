# Negative completion test using synthetic CT only.
# Rscript tests/integration/tampered_completion.R trusted|confidential RUN_DIR
# SIMULATED / NO HARDWARE CONFIDENTIALITY.
suppressPackageStartupMessages({library(DSI); library(DSLite); library(resourcer)
  library(dsHPC); library(dsImaging); library(dsImagingClient)})
args <- commandArgs(TRUE)
mode <- match.arg(args[1], c("trusted", "confidential"))
state <- normalizePath(args[2], mustWork = FALSE)
scripts <- normalizePath("tests/integration")
source(file.path(scripts, "helpers.R"))
dir.create(state, recursive = TRUE, showWarnings = FALSE)
if (length(list.files(state))) stop("Use a fresh integration run directory.")
invisible(processx::run(integration_python(), c(file.path(scripts, "make_fixture.py"),
  file.path(state, "data"), "--kind", "foundation"), timeout = 30))
server <- integration_site(file.path(state, "site_a"),
  file.path(state, "data", "site_a", "manifest.yaml"), "site_a", mode, scripts,
  tamper = TRUE)
server$scope(function() prepare("foundation-model", variant = "synthetic",
                                python = integration_python(), enable = TRUE))
assign("tampered_site", server, envir = .GlobalEnv)
conns <- list(site_a = DSI::dsConnect(DSLite::DSLite(), name = "site_a", url = "tampered_site"))
tryCatch({
  ds.imaging.init(conns, resource = "images", symbol = "img")
  run <- ds.imaging.foundation_model(conns, profile = "pai_ct_synthetic_v1",
                                    symbol = "tampered_run")
  # First tick computes/signs then changes bytes; second tick verifies/rejects.
  integration_tick(server)
  failed <- try(integration_tick(server), silent = TRUE)
  stopifnot(inherits(failed, "try-error"))
  server$scope(function() {
    db <- dsHPC:::.db_connect()
    on.exit(dsHPC:::.db_close(db))
    stopifnot(identical(DBI::dbGetQuery(db, "SELECT state FROM jobs")$state, "FAILED"),
      DBI::dbGetQuery(db, "SELECT count(*) n FROM delegation_acceptances")$n == 0L,
      DBI::dbGetQuery(db, "SELECT count(*) n FROM outputs WHERE kind='artifact_file'")$n == 0L)
    assets <- dsImaging:::.asset_db_connect()
    on.exit(dsImaging:::.asset_db_close(assets), add = TRUE)
    stopifnot(DBI::dbGetQuery(assets, "SELECT count(*) n FROM assets")$n == 0L)
  })
  evidence <- list(mode = mode, warning = "SIMULATED / NO HARDWARE CONFIDENTIALITY",
    signed_bytes_tampered = TRUE, accepted_completions = 0L, published_assets = 0L, pass = TRUE)
  jsonlite::write_json(evidence, file.path(state, "evidence.json"), auto_unbox = TRUE, pretty = TRUE)
  print(evidence)
}, finally = DSI::dsDisconnect(conns$site_a))
