# Separate, administrator-only DSLite stand-in. No study contracts or ledgers.
# Usage from the server source: Rscript tests/integration/plug_and_play_admin.R RUN_DIR
# Requires DSIMAGING_TEST_PYTHON pointing at the prepared radiomics environment.
suppressPackageStartupMessages({library(DSI); library(DSLite); library(resourcer)
  library(dsHPC); library(dsImaging); library(dsImagingClient)})
state <- normalizePath(commandArgs(TRUE)[1], mustWork = FALSE)
scripts <- normalizePath("tests/integration")
source(file.path(scripts, "helpers.R"))
dir.create(state, recursive = TRUE, showWarnings = FALSE)
stopifnot(length(list.files(state)) == 0L)
code <- paste("import sys; from pathlib import Path; sys.path.insert(0,sys.argv[1]);",
  "from make_fixture import create;",
  "[(create(Path(sys.argv[2])/site/'images',site,'radiomics',12),",
  "create(Path(sys.argv[2])/site/'foundation',site,'foundation',12)) for site in ('site_a','site_b')]")
invisible(processx::run(integration_python(), c("-c", code, scripts, file.path(state,"data")), timeout=60000))
# A real installation has a running dsHPC worker. This in-process scheduler is
# the DSLite service substitute and runs only on the server side of DSI calls.
base_aggregate <- IntegrationServer$public_methods$aggregate
IntegrationServer$set("public", "aggregate", function(sid, expr) {
  tryCatch({
    integration_tick(self)
    self$scope(function() super$aggregate(sid, expr))
  }, error = function(e) {
    cat("ADMIN SERVICE DIAGNOSTIC: ", conditionMessage(e), "\n", file = stderr())
    stop(e)
  })
}, overwrite = TRUE)
servers <- list()
builder <- DSI::DSLoginBuilder$new()
for (site in c("site_a", "site_b")) {
  root <- file.path(state, "data", site)
  foundation_manifest <- file.path(root, "foundation", "manifest.yaml")
  doc <- jsonlite::fromJSON(foundation_manifest, simplifyVector=FALSE)
  doc$dataset_id <- paste0(site, "_foundation")
  jsonlite::write_json(doc, foundation_manifest, auto_unbox=TRUE, pretty=TRUE)
  # Twelve distinct synthetic patients retain the ordinary GLM gates while
  # keeping per-image voxel collection scheduling inside a bounded test run.
  index <- 0:11
  clinical <- data.frame(patient_id=sprintf(paste0(site,"_person_%02d"), index),
    endpoint=as.integer((index + match(site,c("site_a","site_b"))) %% 3 == 0),
    time=400 + (index * (83 + 10*match(site,c("site_a","site_b")))) %% 1400,
    event=as.integer(index %% 5 != 0))
  resource <- resourcer::newResource("foundation_images",
    url=paste0("imaging+dataset://",site,"_foundation"))
  server <- integration_site(file.path(state,site), file.path(root,"images","manifest.yaml"),
    site, "trusted", scripts, tables=list(clinical=clinical),
    extra_resources=list(foundation_images=resource), packages=c("dsBase","dsSurvival","dsImaging","dsHPC"))
  # Thresholds come from installed dsBase defaults, not imaging options.
  server$site_opts <- server$site_opts[!grepl("nfilter|privacy_profile|runtime_revision", names(server$site_opts))]
  server$site_env <- server$site_env[names(server$site_env) != "DSHPC_RUNTIME_REVISION"]
  registry <- yaml::read_yaml(server$site_opts$dsimaging.registry_path)
  registry[[paste0(site,"_foundation")]] <- list(enabled=TRUE, backend="file", manifest_uri=foundation_manifest)
  yaml::write_yaml(registry, server$site_opts$dsimaging.registry_path)
  server$scope(function() {
    prepare("radiomics-cpu", python=integration_python())
    prepare("segmentation-cpu", variant="threshold", python=integration_python())
    prepare("foundation-model", variant="synthetic", python=integration_python())
  })
  servers[[site]] <- server
  assign(paste0("pnp_",site), server, envir=.GlobalEnv)
  builder$append(server=site,url=paste0("pnp_",site),table="clinical",driver="DSLiteDriver")
}
source(system.file("examples", "plug-and-play.R", package="dsImagingClient"))
result <- plug_and_play(builder$build(), profile="pai_ct_synthetic_v1",
  foundation_resource="foundation_images")
# dsBaseClient::ds.auc returns one AUC/standard error pair per site.
stopifnot(identical(names(result$auc), c("site_a", "site_b")),
  all(vapply(result$auc, function(x) identical(names(x), c("AUC", "se")) &&
    is.finite(x$AUC) && x$AUC >= 0 && x$AUC <= 1 &&
    is.finite(x$se) && x$se >= 0, logical(1))))
# Only aggregate analyst results enter this evidence file.
jsonlite::write_json(result, file.path(state,"analyst-output.json"), auto_unbox=TRUE, pretty=TRUE, digits=16)
cat("\nPASS: analyst-only segmentation, radiomics, voxel ROI, 4096 embeddings, clinical merge, logistic, Cox, meta-analysis, Dice.\n")
