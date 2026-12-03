# Administrator/controller setup. Analyst calls are isolated in voxel_analyst.R.
# Rscript tests/integration/voxel_study.R trusted RUN_DIR
suppressPackageStartupMessages({library(DSI); library(DSLite); library(resourcer)
  library(dsHPC); library(dsImaging); library(dsImagingClient)})
args <- commandArgs(TRUE)
mode <- match.arg(args[1], c("trusted", "confidential"))
state <- normalizePath(args[2], mustWork = FALSE)
scripts <- normalizePath("tests/integration")
source(file.path(scripts, "helpers.R"))
source(file.path(scripts, "voxel_analyst.R"))
dir.create(state, recursive = TRUE, showWarnings = FALSE)
if (length(list.files(state))) stop("Use a fresh integration run directory.")
invisible(processx::run(integration_python(), c(file.path(scripts, "make_fixture.py"),
  file.path(state, "data"), "--kind", "radiomics"), timeout = 30))
servers <- conns <- list()
for (site in c("site_a", "site_b")) {
  server <- integration_site(file.path(state, site),
    file.path(state, "data", site, "manifest.yaml"), site, mode, scripts)
  server$scope(function() prepare("radiomics-cpu", python = integration_python(), enable = TRUE))
  server$scope(function() prepare("segmentation-cpu", variant = "threshold",
    python = integration_python(), enable = TRUE))
  assign(paste0("integration_", site), server, envir = .GlobalEnv)
  servers[[site]] <- server
  conns[[site]] <- DSI::dsConnect(DSLite::DSLite(), name = site,
    url = paste0("integration_", site))
}
tryCatch({
  submitted <- voxel_submit(conns)
  result <- integration_wait(servers, submitted$run$status)
  public <- voxel_complete(conns, submitted$run)
  other <- voxel_other_submit(conns, submitted$study)
  direct <- integration_wait(servers, function() ds.imaging.workflow.status(conns, other$direct))
  segmented <- integration_wait(servers, other$collection$status)
  chained <- integration_wait(servers, function() ds.imaging.workflow.status(conns, other$chained))
  for (status in list(direct, segmented, chained))
    stopifnot(all(vapply(status, function(x) identical(x$state, "PUBLISHED"), logical(1))))
  private_means <- list()
  for (site in names(servers)) {
    server <- servers[[site]]
    server$scope(function() {
      session <- server$getSession(server$getSessionIds()[1])
      stopifnot(identical(names(get("maps", session)), "capability"),
        !exists("forbidden_map_table", session, inherits = FALSE))
      contract <- dsImaging:::.resolve_imaging_reference("maps", session)
      stopifnot(contract$kind == "voxel_map_root", length(contract$asset$voxel_manifest$samples) == 4L)
      imaging_map_summary_register("voxel_roi", "img", result[[site]]$asset_id,
        "original_firstorder_Mean", owner_env = session, min_patients = 3L)
      manifest <- contract$asset$voxel_manifest
      private_means[[site]] <<- vapply(c("mean", "q25", "q50", "q75"), function(statistic)
        mean(vapply(manifest$samples, function(sample)
          sample$maps$original_firstorder_Mean$roi[[statistic]], numeric(1))), numeric(1))
      # Changed registrations cannot turn repeats into differencing queries.
      rejected <- tryCatch({imaging_map_summary_register("changed", "img", result[[site]]$asset_id,
        "original_firstorder_Entropy", owner_env = session, min_patients = 3L); FALSE}, error = function(e) TRUE)
      stopifnot(rejected)
    })
  }
  summaries <- voxel_summary(conns)
  for (site in names(summaries)) stopifnot(isTRUE(all.equal(
    summaries[[site]]$estimates$patient_mean, unname(private_means[[site]]), tolerance = 1e-10)))
  encoded <- jsonlite::toJSON(list(public = public, summaries = summaries), auto_unbox = TRUE)
  stopifnot(!grepl("[.]nii|/workspace/|scan_0|person_0|source_geometry|file_integrity|roi_voxels|path_or_root", encoded))
  reference <- submitted$run$reference()
  submitted$study$close()
  for (connection in conns) DSI::dsDisconnect(connection)
  for (site in names(conns)) conns[[site]] <- DSI::dsConnect(DSLite::DSLite(), name = site,
    url = paste0("integration_", site))
  study <- ds.imaging.open(conns, resource = "images", symbol = "img")
  recovered <- study$recover(reference)
  stopifnot(identical(vapply(recovered$status(), `[[`, "", "asset_id"),
    vapply(result, `[[`, "", "asset_id")), identical(voxel_summary(conns), summaries))
  # Administrator-side corruption must revoke both public routes, without
  # returning the private path, metadata, or bytes in an error message.
  server <- servers$site_a
  map <- server$scope(function() {
    session <- server$getSession(server$getSessionIds()[1])
    authorized <- dsImaging:::.authorized_imaging_dataset("img", owner_env = session)
    asset <- dsImaging:::.imaging_reference_asset(authorized, result$site_a$asset_id)$asset
    file.path(asset$path_or_root, asset$voxel_manifest$samples[[1L]]$primary)
  })
  original <- readBin(map, "raw", n = file.info(map)$size)
  writeBin(c(original, as.raw(0)), map)
  tryCatch(voxel_tampered(conns["site_a"], result["site_a"]),
    finally = writeBin(original, map))
  counts <- integration_acceptance_counts(servers)
  stopifnot(all(counts >= 4L))
  evidence <- list(mode = mode, warning = "SIMULATED / NO HARDWARE CONFIDENTIALITY",
    signed_acceptances = counts, maps_private = TRUE, reference_contract = TRUE,
    direct_and_segmented_workflows = TRUE,
    tampered_reference_and_summary_rejected = TRUE,
    table_assignment_rejected = TRUE, reconnect_recovery = TRUE,
    summaries = summaries, pass = TRUE)
  jsonlite::write_json(evidence, file.path(state, "evidence.json"), auto_unbox = TRUE, pretty = TRUE)
  print(evidence)
}, finally = for (connection in conns) try(DSI::dsDisconnect(connection), silent = TRUE))
