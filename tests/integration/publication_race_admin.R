# Run from dsImaging source with the four installed development packages:
# Rscript tests/integration/publication_race_admin.R RUN_DIRECTORY [failure]
# Wholly synthetic DSLite regression; separate worker, deterministic barrier.
suppressPackageStartupMessages({library(DSI); library(DSLite); library(resourcer)
  library(dsHPC); library(dsImaging); library(dsImagingClient)})
source("tests/integration/helpers.R")
source("tests/integration/external_worker.R")
state <- normalizePath(commandArgs(TRUE)[[1]], mustWork = FALSE)
inject_failure <- "failure" %in% commandArgs(TRUE)[-1L]
dir.create(state, recursive = TRUE, showWarnings = FALSE)
stopifnot(length(list.files(state)) == 0L)
scripts <- normalizePath("tests/integration")
invisible(processx::run(integration_python(), c(file.path(scripts, "make_fixture.py"),
  file.path(state, "data"), "--kind", "radiomics"), timeout = 60000))
server <- integration_site(file.path(state, "site_a"),
  file.path(state, "data/site_a/manifest.yaml"), "site_a", "trusted", scripts)
invisible(server$scope(function() prepare("radiomics-cpu", python = integration_python())))
builder <- DSI::DSLoginBuilder$new()
builder$append(server = "site_a", url = "server", driver = "DSLiteDriver")
conns <- DSI::datashield.login(builder$build(), assign = FALSE)
options(datashield.errors.print = FALSE, datashield.errors.stop = TRUE, datashield.progress = FALSE)
worker <- integration_external_worker(server, barrier = TRUE)
tryCatch({
  study <- ds.imaging.open(conns, resource = "images", newobj = "study")
  run <- study$radiomics(masks = "masks",
    profile = ds.imaging.radiomics.profile.demo_ct_firstorder())$submit()
  # Administrator synchronization only: do not poll status until all items are
  # durably completed while the final execution is held RUNNING.
  ready <- file.path(server$site_opts$dshpc.home, "publisher-ready")
  started <- Sys.time()
  while (!file.exists(ready)) {
    stopifnot(worker$is_alive(), difftime(Sys.time(), started, units = "secs") < 180)
    Sys.sleep(0.1)
  }
  cat("REACHED: completed items with a RUNNING execution job\n")
  if (inject_failure) server$scope(function() {
    db <- dsImaging:::.asset_db_connect()
    on.exit(dsImaging:::.asset_db_close(db))
    # Emulate a different child having failed while the final publisher is
    # still active. This exercises the error seen in the real Opal log.
    DBI::dbExecute(db, "UPDATE asset_items SET status = 'failed',
      error = 'Injected synthetic failure' WHERE rowid =
      (SELECT MIN(rowid) FROM asset_items)")
  })
  timeout_error <- tryCatch({run$wait(timeout = 0.3, poll_interval = 0.05); NULL},
    error = conditionMessage)
  if (!is.character(timeout_error) || !grepl("Imaging wait timed out", timeout_error, fixed = TRUE)) {
    cat("Observed wait: ", timeout_error, "\n", sep = "")
    cat(paste(unlist(DSI::datashield.errorMessages()), collapse = "\n"), "\n")
    stop("wait must remain pending at the publication barrier.")
  }
  held <- run$status()$site_a
  stopifnot(!held$is_done, identical(held$state, "RUNNING"), is.null(held$asset_id))
  file.create(file.path(server$site_opts$dshpc.home, "publisher-release"))
  if (inject_failure) {
    failure <- tryCatch({run$wait(timeout = 60, poll_interval = 0.05); NULL},
      error = conditionMessage)
    stopifnot(grepl("Imaging workflow failed or was cancelled on: site_a", failure, fixed = TRUE),
      identical(run$status()$site_a$state, "FAILED"))
    cat("PASS: active failure waits for execution, then reports a terminal workflow error\n")
  } else {
    run$wait(timeout = 60, poll_interval = 0.05)
    published <- run$status()
    stopifnot(published$site_a$is_done, identical(published$site_a$state, "PUBLISHED"))
    run$assign("features", columns = "original_firstorder_Mean")
    ref <- run$reference()
    outputs <- dsHPCClient::ds.hpc.outputs(conns, ref$tracking_ids)$per_site$site_a
    stopifnot(nrow(outputs) == 1L, outputs$classification == "server_reusable")
    dsHPCClient::ds.hpc.load_output(conns, ref$tracking_ids, outputs$name[[1]], symbol = "shared")
    for (i in 1:3) stopifnot(identical(run$status(), published))
    DSI::dsDisconnect(conns$site_a)
    conns <- DSI::datashield.login(builder$build(), assign = FALSE)
    recovered <- ds.imaging.open(conns, resource = "images", newobj = "study")$recover(ref)
    recovered$wait(timeout = 5, poll_interval = 0.05)
    stopifnot(identical(recovered$status(), published))
    recovered$assign("features", columns = "original_firstorder_Mean")
    cat("PASS: external worker wait, publication, assignment, shared output and reconnect\n")
  }
}, error = function(e) {
  cat(paste(unlist(DSI::datashield.errorMessages()), collapse = "\n"), "\n")
  stop(e)
}, finally = {
  worker$kill()
  try(DSI::dsDisconnect(conns$site_a), silent = TRUE)
})
