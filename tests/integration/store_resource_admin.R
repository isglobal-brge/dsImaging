# Administrator: use a released store + its Resource. The prepared profile is a
# local DSLite stand-in for an installed service, defined in store_profile.R.
# Rscript tests/integration/store_resource_admin.R STATE SETTINGS CREDENTIALS_OR_DASH MODE
suppressPackageStartupMessages({library(DSI);library(DSLite);library(resourcer)
  library(dsHPC);library(dsImaging);library(dsImagingClient)})
`%||%`<-function(x,y) if(is.null(x)) y else x
args<-commandArgs(TRUE)
state<-normalizePath(args[1],mustWork=FALSE)
dir.create(state,recursive=TRUE,showWarnings=FALSE,mode='0700')
settings<-jsonlite::fromJSON(args[2],simplifyVector=FALSE)
credentials<-if(args[3]=='-') list() else jsonlite::fromJSON(args[3],simplifyVector=FALSE)
resource<-dsImaging::imaging_collection_resource(settings,
  identity=credentials$read_access_key %||% credentials$access_key,
  secret=credentials$read_secret_key %||% credentials$secret_key)
# Ordinary clinical fixture: these public pseudonyms are already in the store.
patients<-if(args[4]=='synthetic') sprintf('synthetic-%02d',1:12) else
  c('LUNG1-001','LUNG1-002','LCTSC-Test-S1-101')
clinical<-data.frame(patient_id=patients,age=seq_along(patients)+40)
source('tests/integration/store_profile.R')
collection_server<-prepared_collection_profile(state,resource,clinical)
builder<-DSI::DSLoginBuilder$new()
builder$append(server='site',url='collection_server',table='clinical',driver='DSLiteDriver')
source(system.file('examples','store-collection.R',package='dsImagingClient'))
result<-store_collection_analysis(builder$build(),expect_small_cohort=args[4]!='synthetic')
saveRDS(result,file.path(state,'analyst-results.rds'))
cat('PASS: released Resource, analyst QC, patient assignment, clinical merge, dsBase GLM contract.\n')
