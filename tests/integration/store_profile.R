# Prepared service fixture, separate from collection administration and analysts.
# SIMULATED transport / NO HARDWARE CONFIDENTIALITY. Uses the existing integration
# scheduler and capability preparation; no per-study registration or thresholds.
source('tests/integration/helpers.R')
IntegrationServer$set('public','aggregate',function(sid,expr) {
  integration_tick(self)
  self$scope(function() super$aggregate(sid,expr))
},overwrite=TRUE)
prepared_collection_profile <- function(state,resource,clinical) {
  for (dir in c('hpc','hpc/artifacts','hpc/runners','hpc/publish','hpc/staging','hpc/locks','imaging','dslite'))
    dir.create(file.path(state,dir),recursive=TRUE,showWarnings=FALSE,mode='0700')
  policy<-integration_policy(file.path(state,'hpc'),'trusted',normalizePath('tests/integration'))
  doc<-jsonlite::fromJSON(policy$dshpc.delegation_policy_file,simplifyVector=FALSE)
  doc$max_input_bytes<-512*1024^2
  jsonlite::write_json(doc,policy$dshpc.delegation_policy_file,auto_unbox=TRUE)
  opts<-c(list(dshpc.home=file.path(state,'hpc'),dsimaging.data_dir=file.path(state,'imaging'),
    dsimaging.analysis.home=file.path(state,'imaging'),dsimaging.asset_db=file.path(state,'imaging/assets.sqlite'),
    dshpc.worker_autostart=FALSE,dshpc.mode='development',dshpc.executor_backend='external',
    dshpc.max_retries=0L,dshpc.backend_command_timeout_secs=240,installation_test=TRUE),policy)
  server<-IntegrationServer$new(tables=list(clinical=clinical),resources=list(images=resource),
    config=DSLite::defaultDSConfiguration(include=c('dsBase','dsImaging','dsHPC')),strict=TRUE,home=file.path(state,'dslite'))
  server$site_opts<-opts
  server$site_env<-c(DSHPC_HOME=opts$dshpc.home,DSIMAGING_DATA_DIR=opts$dsimaging.data_dir,
    DSIMAGING_ANALYSIS_HOME=opts$dsimaging.analysis.home,DSIMAGING_ASSET_DB=opts$dsimaging.asset_db,
    DSHPC_DISABLE_AUTOSTART='1')
  server$scope(function() {
    db<-dsHPC:::.db_connect();dsHPC:::.db_close(db)
    dsImaging::prepare('radiomics-cpu',python=integration_python())
  })
  server
}
