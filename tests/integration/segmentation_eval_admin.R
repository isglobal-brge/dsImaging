# Administrator/service-only DSLite acceptance. Analyst scripts are separately
# installed in dsImagingClient/inst/examples and contain no server calls.
# Usage: Rscript tests/integration/segmentation_eval_admin.R FRESH_RUN_DIR [SPEC.json]
# Optional SEG_EVAL_EXPERIMENTS=lungmask,totalseg,rider,ibsi selects available cases.
# Without SPEC this makes distinct synthetic patients; real SPEC never duplicates
# patients to evade dsBase disclosure rules. Model outputs can be admitted assets.
suppressPackageStartupMessages({library(DSI); library(DSLite); library(resourcer)
  library(dsHPC); library(dsImaging); library(dsImagingClient)})
args <- commandArgs(TRUE)
state <- normalizePath(args[1], mustWork=FALSE)
scripts <- normalizePath('tests/integration')
source(file.path(scripts,'helpers.R'))
dir.create(state, recursive=TRUE, showWarnings=FALSE)
stopifnot(length(list.files(state)) == 0L)
command <- c(file.path(scripts,'seg_eval_fixture.py'),state,
  if(length(args)>1) c('--spec',normalizePath(args[2])),
  if(nzchar(Sys.getenv('SEG_EVAL_EXPERIMENTS'))) c('--experiments',Sys.getenv('SEG_EVAL_EXPERIMENTS')))
invisible(processx::run(integration_python(),command,timeout=120000))
spec <- jsonlite::read_json(file.path(state,'fixture.json'), simplifyVector=FALSE)
IntegrationServer$set('public','aggregate',function(sid,expr) {
  integration_tick(self)
  self$scope(function() super$aggregate(sid,expr))
},overwrite=TRUE)
IntegrationServer$set('public','assignResource',function(sid,symbol,name) {
  tryCatch(self$scope(function() super$assignResource(sid,symbol,name)),error=function(e) {
    cat('ADMIN resource diagnostic: ',conditionMessage(e),'\n',file=stderr()); stop(e)
  })
},overwrite=TRUE)
IntegrationServer$set('public','assignExpr',function(sid,symbol,expr) {
  tryCatch(self$scope(function() super$assignExpr(sid,symbol,expr)),error=function(e) {
    cat('ADMIN assignment diagnostic: ',conditionMessage(e),'\n',file=stderr()); stop(e)
  })
},overwrite=TRUE)
results <- list()
# dsBase model objects include family closures/formulas. Preserve the released
# objects in RDS and make a plain JSON representation for the evidence report.
json_evidence <- function(x) {
  if(is.function(x)) return("<R function; retained in analyst-output.rds>")
  if(is.environment(x)) return("<R environment omitted from JSON>")
  if(is.language(x) || is.expression(x)) return(paste(deparse(x),collapse=" "))
  if(is.data.frame(x)) return(lapply(x,json_evidence))
  if(is.list(x)) return(lapply(x,json_evidence))
  if(is.object(x) && !is.matrix(x) && !is.array(x)) return(unclass(x))
  x
}
write_evidence <- function(results) {
  saveRDS(results,file.path(state,'analyst-output.rds'))
  jsonlite::write_json(json_evidence(results),file.path(state,'analyst-output.json'),
    auto_unbox=TRUE,pretty=TRUE,digits=16,na='null')
}
for (experiment in names(spec$experiments)) {
  builder <- DSI::DSLoginBuilder$new()
  sites <- spec$experiments[[experiment]]
  for (site in names(sites)) {
    data <- sites[[site]]
    dataset <- paste0(experiment,'_',site)
    patients <- vapply(data$records, `[[`, character(1),'patient_id')
    clinical <- data.frame(patient_id=patients,pediatric=as.numeric(site=='pediatric'))
    stopifnot(!anyDuplicated(clinical$patient_id))
    if (grepl('SYNTHETIC',spec$evidence_label)) {
      i <- seq_along(patients)
      clinical$endpoint <- as.numeric(i%%3==0)
      clinical$time <- 400+(i*83)%%1400
      clinical$event <- as.numeric(i%%5!=0)
    }
    extra <- if(!is.null(data$retest_manifest)) list(retest_images=resourcer::newResource('retest_images',
      url=paste0('imaging+dataset://',dataset,'_retest'))) else list()
    server <- integration_site(file.path(state,dataset),data$manifest,dataset,'trusted',scripts,
      tables=list(clinical=clinical),extra_resources=extra,packages=c('dsBase','dsSurvival','dsImaging','dsHPC'))
    # Use upstream dsBase defaults, without lowering thresholds for small samples.
    server$site_opts <- server$site_opts[!grepl('nfilter|privacy_profile|runtime_revision',names(server$site_opts))]
    server$site_env <- server$site_env[names(server$site_env)!='DSHPC_RUNTIME_REVISION']
    if(!is.null(data$retest_manifest)) {
      registry <- yaml::read_yaml(server$site_opts$dsimaging.registry_path)
      registry[[paste0(dataset,'_retest')]] <- list(enabled=TRUE,backend='file',manifest_uri=data$retest_manifest)
      yaml::write_yaml(registry,server$site_opts$dsimaging.registry_path)
    }
    server$scope(function() prepare('radiomics-cpu',python=integration_python()))
    name <- paste0('segeval_',dataset)
    assign(name,server,envir=.GlobalEnv)
    builder$append(server=site,url=name,table='clinical',driver='DSLiteDriver')
  }
  example <- switch(experiment,lungmask='lungmask-lctsc.R',totalseg='totalsegmentator-v1-pediatric-amos.R',
    rider='rider-test-retest.R',ibsi='ibsi-digital-phantom.R')
  source(system.file('examples',example,package='dsImagingClient'))
  label <- spec$evidence_labels[[experiment]]
  if(is.null(label)) label <- spec$evidence_label
  common <- list(logins=builder$build(),evidence_label=label)
  if(experiment=='lungmask') {
    extra <- if(grepl('SYNTHETIC',spec$evidence_label)) list(glm_formula='linked$endpoint ~ linked$dice',
      cox_formula='survival::Surv(time, event) ~ dice',auc=list(pred='linked$dice',y='linked$endpoint')) else list()
    results[[experiment]] <- do.call(lungmask_lctsc,c(common,list(predicted_asset='predictions'),extra))
  } else if(experiment=='totalseg') {
    results[[experiment]] <- do.call(totalsegmentator_v1_pediatric_amos,c(common,list(predicted_asset='predictions')))
  } else if(experiment=='rider') {
    results[[experiment]] <- do.call(rider_test_retest,common)
  } else results[[experiment]] <- do.call(ibsi_digital_phantom,common)
  # Retain completed aggregate evidence if a later independent experiment fails.
  write_evidence(results)
}
# Only released aggregate objects enter the analyst evidence.
write_evidence(results)
cat('\nPASS: analyst examples completed over strict DSI/DSLite with ordinary dsBase gates.\n')
