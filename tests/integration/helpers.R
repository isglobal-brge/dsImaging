# Synthetic integration utilities. Not part of the installed DataSHIELD API.
# Every delegated run here is SIMULATED / NO HARDWARE CONFIDENTIALITY.

integration_python <- function() {
  value <- Sys.getenv("DSIMAGING_TEST_PYTHON", "")
  if (!nzchar(value)) stop("Set DSIMAGING_TEST_PYTHON to the prepared radiomics Python.")
  if (!file.exists(value)) stop("The prepared Python executable is unavailable.")
  # Resolve the directory only: resolving the venv's executable symlink loses
  # its pyvenv.cfg and silently selects the system Python's dependencies.
  file.path(normalizePath(dirname(value), mustWork = TRUE), basename(value))
}

integration_policy <- function(home, mode, scripts, tamper = FALSE,
                               registry = file.path(home, "runners")) {
  dir.create(home, recursive = TRUE, showWarnings = FALSE, mode = "0700")
  python <- integration_python()
  module <- system.file("delegation", package = "dsHPC")
  directory <- file.path(home, "synthetic-identities")
  dir.create(directory, mode = "0700")
  code <- paste(
    "import sys,json,pathlib; sys.path.insert(0,sys.argv[1]); import dshpc_delegation as d;",
    "from cryptography.hazmat.primitives.asymmetric import ed25519; root=pathlib.Path(sys.argv[2]);",
    "keys={k:ed25519.Ed25519PrivateKey.generate() for k in ('controller','supervisor','authority')};",
    "[d.write_private_key(root/(k+'.pem'),v) for k,v in keys.items()];",
    "print(json.dumps({k:d.public(v) for k,v in keys.items()}))")
  keys <- jsonlite::fromJSON(processx::run(python, c("-c", code, module, directory), timeout = 20)$stdout)
  policy <- list(mode = mode, production = FALSE,
    controller_private_key_file = file.path(directory, "controller.pem"),
    supervisor_public_key = keys$supervisor,
    max_input_bytes = 128 * 1024^2, max_output_bytes = 32 * 1024^2, max_files = 2048L)
  if (identical(mode, "confidential")) policy <- c(policy, list(verifier = "simulated",
    image_digest = paste0("sha256:", strrep("a", 64L)),
    simulated_authority_public_key = keys$authority,
    broker_directory = file.path(home, "synthetic-broker"), bootstrap_command = "/usr/bin/true"))
  path <- file.path(home, "delegation-policy.json")
  jsonlite::write_json(policy, path, auto_unbox = TRUE, pretty = TRUE)
  Sys.chmod(path, "0600")
  submit <- file.path(home, "synthetic-submit")
  args <- c(python, file.path(scripts, "signed_submit.py"), "--module", module,
    "--policy", path, "--identities", directory, "--registry", registry,
    if (tamper) "--tamper")
  writeLines(c("#!/bin/sh", "set -eu", paste("exec", paste(shQuote(args), collapse = " "))), submit)
  status <- file.path(home, "synthetic-status")
  writeLines(c("#!/bin/sh", "echo SUCCEEDED 0"), status)
  Sys.chmod(c(submit, status), "0700")
  list(dshpc.delegation_policy_file = path, dshpc.delegation_python = python,
       dshpc.external_submit_cmd = submit, dshpc.external_status_cmd = status)
}

IntegrationServer <- R6::R6Class("IntegrationServer", inherit = DSLite::DSLiteServer,
  public = list(site_opts = NULL, site_env = NULL,
    scope = function(fn) withr::with_options(self$site_opts,
      withr::with_envvar(self$site_env, fn())),
    assignResource = function(sid, symbol, name)
      self$scope(function() super$assignResource(sid, symbol, name)),
    assignExpr = function(sid, symbol, expr)
      self$scope(function() super$assignExpr(sid, symbol, expr)),
    aggregate = function(sid, expr)
      self$scope(function() super$aggregate(sid, expr))))
methods::setOldClass(c("IntegrationServer", "DSLiteServer"))

integration_site <- function(state, manifest_path, dataset, mode, scripts, tamper = FALSE,
    tables = list(), extra_resources = list(), packages = c("dsImaging", "dsHPC")) {
  for (directory in c("hpc", "hpc/artifacts", "hpc/runners", "hpc/publish",
                      "hpc/staging", "hpc/locks", "imaging", "dslite"))
    dir.create(file.path(state, directory), recursive = TRUE, showWarnings = FALSE, mode = "0700")
  registry <- file.path(state, "imaging/registry.yaml")
  yaml::write_yaml(c(list(schema_version = 1L), setNames(list(list(enabled = TRUE,
    backend = "file", manifest_uri = normalizePath(manifest_path))), dataset)), registry)
  opts <- c(list(dshpc.home = file.path(state, "hpc"),
    dsimaging.data_dir = file.path(state, "imaging"),
    dsimaging.analysis.home = file.path(state, "imaging"),
    dsimaging.asset_db = file.path(state, "imaging/assets.sqlite"),
    dsimaging.registry_path = registry,
    dshpc.runtime_revision = strrep("d", 64L),
    dshpc.worker_autostart = FALSE, dshpc.mode = "development",
    dshpc.executor_backend = "external", dshpc.max_retries = 0L,
    dshpc.backend_command_timeout_secs = 200,
    installation_test = TRUE),
    # Operator executables and keys live outside the mutable worker home:
    # dsHPC remediates that home's file modes when a fresh worker loads it.
    integration_policy(file.path(state, "controller"), mode, scripts, tamper,
      registry = file.path(state, "hpc/runners")))
  env <- c(DSHPC_HOME = opts$dshpc.home, DSIMAGING_DATA_DIR = opts$dsimaging.data_dir,
    DSIMAGING_ANALYSIS_HOME = opts$dsimaging.analysis.home,
    DSIMAGING_ASSET_DB = opts$dsimaging.asset_db, DSIMAGING_REGISTRY_PATH = registry,
    DSHPC_DISABLE_AUTOSTART = "1", DSHPC_RUNTIME_REVISION = opts$dshpc.runtime_revision)
  resource <- resourcer::newResource("images", url = paste0("imaging+dataset://", dataset))
  server <- IntegrationServer$new(tables = tables, resources = c(list(images = resource), extra_resources),
    config = DSLite::defaultDSConfiguration(include = packages),
    strict = TRUE, home = file.path(state, "dslite"))
  server$site_opts <- opts
  server$site_env <- env
  server$scope(function() {
    db <- dsHPC:::.db_connect()
    dsHPC:::.db_close(db)
  })
  server
}

integration_tick <- function(server) server$scope(function() {
  db <- dsHPC:::.db_connect()
  on.exit(dsHPC:::.db_close(db))
  dsHPC:::.worker_reap(db)
  dsHPC:::.worker_dispatch(db)
  failed <- DBI::dbGetQuery(db, "SELECT error_message FROM jobs WHERE state = 'FAILED'")
  if (nrow(failed)) stop("Synthetic worker failure: ", paste(unique(failed$error_message), collapse = "; "))
})

integration_wait <- function(servers, status, timeout = 240) {
  started <- Sys.time()
  repeat {
    for (server in servers) integration_tick(server)
    result <- status()
    if (all(vapply(result, function(x) isTRUE(x$is_done), logical(1)))) return(result)
    if (any(vapply(result, function(x) x$state %in% c("FAILED", "CANCELLED"), logical(1))))
      stop("Synthetic workflow failed; inspect site-local durable job diagnostics.")
    if (as.numeric(difftime(Sys.time(), started, units = "secs")) > timeout)
      stop("Bounded synthetic workflow timed out.")
    Sys.sleep(0.05)
  }
}

integration_acceptance_counts <- function(servers) vapply(servers, function(server)
  server$scope(function() {
    db <- dsHPC:::.db_connect()
    on.exit(dsHPC:::.db_close(db))
    as.integer(DBI::dbGetQuery(db, "SELECT count(*) n FROM delegation_acceptances")$n)
  }), integer(1))
