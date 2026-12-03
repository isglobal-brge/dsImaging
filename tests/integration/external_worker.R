# Administrator-only worker fixture. Uses a separate R process and the real
# dsHPC scheduler/executor. The optional barrier pauses the last item publisher
# after its durable completion but before its execution job becomes terminal.
integration_external_worker <- function(server, barrier = FALSE) {
  home <- server$site_opts$dshpc.home
  callr::r_bg(function(opts, env, barrier, home) {
    options(opts)
    do.call(Sys.setenv, as.list(env))
    suppressPackageStartupMessages({library(dsHPC); library(dsImaging)})
    if (barrier) {
      publish <- dsHPC:::.execute_publish
      testthat::local_mocked_bindings(.execute_publish = function(job_id, step, output_dir, db) {
        value <- publish(job_id, step, output_dir, db)
        generation_id <- step$config$domain_step$config$generation_id
        if (!is.null(generation_id)) {
          barrier_items <- dsImaging::get_generation_items(generation_id)
          if (nrow(barrier_items) > 0L && all(barrier_items$status == "completed") &&
              !file.exists(file.path(home, "publisher-ready"))) {
            file.create(file.path(home, "publisher-ready"))
            barrier_started <- Sys.time()
            while (!file.exists(file.path(home, "publisher-release"))) {
              if (difftime(Sys.time(), barrier_started, units = "secs") > 45)
                stop("Publication test barrier timed out.")
              Sys.sleep(0.05)
            }
          }
        }
        value
      }, .package = "dsHPC")
    }
    db <- dsHPC:::.db_connect()
    on.exit(dsHPC:::.db_close(db))
    started <- Sys.time()
    while (difftime(Sys.time(), started, units = "secs") < 600) {
      dsHPC:::.worker_reap(db)
      dsHPC:::.worker_dispatch(db)
      Sys.sleep(0.05)
    }
    stop("External integration worker exceeded its time budget.")
  }, args = list(server$site_opts, server$site_env, barrier, home),
  libpath = .libPaths(), stdout = file.path(home, "worker.log"),
  stderr = file.path(home, "worker-error.log"), supervise = TRUE)
}
