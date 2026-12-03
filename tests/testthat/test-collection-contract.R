test_that('released resources need only their locator and preserve all relations', {
  withr::local_options(list(dsimaging.registry_path='/absent/registry.yaml'))
  f <- write_contract_collection(withr::local_tempdir())
  env <- contract_session(f)
  authorized <- dsImaging:::.authorized_imaging_dataset('img',owner_env=env)
  expect_equal(authorized$n_privacy_units,3L)
  expect_length(authorized$privacy_roster$sample_ids,4L)
  snapshot <- authorized$handle$collection_snapshot
  expect_setequal(names(snapshot$records_by_asset),c('images','masks','rt_structures','segments','slides','features'))
  expect_length(snapshot$relations$assets,10L)
  expect_length(snapshot$records_by_asset$masks,1L)
  expect_length(snapshot$records_by_asset$features,2L)
  env$ref <- eval(quote(imagingReferenceDS('img','slides')),env)
  reference <- dsImaging:::.resolve_imaging_reference('ref',env)
  expect_equal(reference$roster$privacy_unit_count,3L)
  expect_length(reference$relations$assets,10L)
  destination <- file.path(withr::local_tempdir(),'staged')
  materialized<-dsImaging:::.materialize_collection_reference('ref',env,destination)
  expect_true(file.exists(file.path(destination,'wsi-p3/slide/Index.dat')))
  expect_true(all(vapply(materialized[[1]]$files,function(x)file.exists(x$local_path),logical(1))))
  expect_length(list.files(destination,recursive=TRUE),3L)
})

test_that('reads reject corrupt bytes and revoke already admitted references', {
  f <- write_contract_collection(withr::local_tempdir())
  env <- contract_session(f)
  env$ref <- eval(quote(imagingReferenceDS('img','images')),env)
  writeBin(charToRaw('corrupt'),f$manifest$assets[[1]]$files[[1]]$uri)
  destination <- file.path(withr::local_tempdir(),'staged')
  expect_error(dsImaging:::.materialize_collection_reference('ref',env,destination),'integrity')
  expect_false(dir.exists(destination))
  location <- dsImaging:::.collection_location(f$uri)
  revoked <- file.path(location$collection_root,'revoked','r-one.json')
  dir.create(dirname(revoked));writeLines('{}',revoked)
  expect_error(dsImaging:::.resolve_imaging_reference('ref',env),'integrity|snapshot')
})

test_that('new current pointers do not change a pinned Resource', {
  f <- write_contract_collection(withr::local_tempdir())
  env <- contract_session(f)
  root <- dsImaging:::.collection_location(f$uri)$collection_root
  writeLines('{"revision":"r-two"}',file.path(root,'current.json'))
  expect_equal(dsImaging:::.authorized_imaging_dataset('img',owner_env=env)$dataset_id,'r-one')
  expect_error(ImagingDatasetResourceClient$new(resourcer::newResource('images',
    paste0('imaging+collection://fixture?manifest=',utils::URLencode(file.path(root,'current.json'),reserved=TRUE),'&revision=r-one'))),'Invalid')
  writeLines('{}',f$uri)
  expect_error(dsImaging:::.authorized_imaging_dataset('img',owner_env=env),'snapshot')
})

test_that('unsupported versions, forged relations and out-of-scope paths fail closed', {
  mutations <- list(
    function(x) {x$contract_version <- '2.0';x},
    function(x) {x$cases[[1]]$patient_id <- 'another';x},
    function(x) {x$series[[1]]$case_id <- 'absent';x},
    function(x) {x$assets[[2]]$asset_id <- x$assets[[1]]$asset_id;x},
    function(x) {x$assets[[1]]$derived_from <- list('image-p2');x$assets[[2]]$derived_from <- list('image-p1');x},
    function(x) {x$assets[[1]]$files[[1]]$uri <- '/etc/passwd';x},
    function(x) {x$assets[[1]]$files[[1]]$relative_path <- '../image.nii';x},
    function(x) {x$assets[[9]]$derived_inputs[[1]]$asset_id <- 'absent';x},
    function(x) {x$assets[[1]]$size <- -1;x},
    function(x) {x$assets[[1]]$source_kind <- NULL;x})
  for(mutate in mutations) {
    f<-write_contract_collection(withr::local_tempdir(),mutate)
    expect_error(ImagingDatasetResourceClient$new(f$resource))
  }
})

test_that('stale derived generations retain lineage but cannot be used as current', {
  f<-write_contract_collection(withr::local_tempdir(),function(x) {x$assets[[9]]$lineage_status<-'stale';x})
  env<-contract_session(f)
  a<-dsImaging:::.authorized_imaging_dataset('img',owner_env=env)
  expect_equal(a$n_privacy_units,3L)
  expect_equal(a$handle$collection_snapshot$relations$assets[[9]]$lineage_status,'stale')
  expect_error(eval(quote(imagingReferenceDS('img','features')),env),'stale')
  expect_s3_class(eval(quote(imagingReferenceDS('img','images')),env),'dsimaging_reference_v1')
})

test_that('transitive input pins and all contributing patients survive sparse lineage', {
  f<-write_contract_collection(withr::local_tempdir(),function(x) {
    parent<-x$assets[[9]]
    x$assets[[10]]$derived_from<-list(parent$asset_id)
    x$assets[[10]]$derived_inputs<-list(list(asset_id=parent$asset_id,revision='r-one',
      sha256=parent$sha256,geometry_sha256=strrep('a',64),files=parent$files,
      generation_id=parent$generation_id))
    x$assets[[9]]$derived_inputs[[1]]$sha256<-strrep('f',64)
    x
  })
  env<-contract_session(f)
  a<-dsImaging:::.authorized_imaging_dataset('img',owner_env=env)
  record<-a$handle$collection_snapshot$records_by_asset$features[[2]]
  expect_equal(record$lineage_status,'stale')
  expect_setequal(record$privacy_ids,c('p1','p2'))
  expect_equal(a$n_privacy_units,3L)
  expect_error(eval(quote(imagingReferenceDS('img','features')),env),'stale')
})

test_that('filesystem resources reject escaped symlinks before byte reads', {
  f<-write_contract_collection(withr::local_tempdir())
  path<-f$manifest$assets[[1]]$files[[1]]$uri
  outside<-withr::local_tempfile();writeLines('private',outside)
  unlink(path);expect_true(file.symlink(outside,path))
  expect_error(ImagingDatasetResourceClient$new(f$resource),'integrity')
})

test_that('partial generation tables assign the full patient cohort with missing values', {
  f<-write_contract_collection(withr::local_tempdir())
  env<-contract_session(f)
  env$imagingLoadAssetDS<-dsImaging::imagingLoadAssetDS
  table<-eval(quote(imagingLoadAssetDS('img','features')),env)
  expect_equal(table$patient_id,c('p1','p2','p3'))
  expect_equal(table$value,c(1,3,NA))
  expect_equal(dsImaging:::.authorized_imaging_dataset('img',owner_env=env)$n_privacy_units,3L)
})

test_that('durable generations reopen relational releases and retain mask source association', {
  f<-write_contract_collection(withr::local_tempdir())
  env<-contract_session(f)
  a<-dsImaging:::.authorized_imaging_dataset('img',owner_env=env)
  context<-dsImaging:::.dataset_context_from_resolved(a,a$manifest,a$privacy_roster)
  generation<-list(dataset_id=a$dataset_id,spec_json=as.character(jsonlite::toJSON(
    list(privacy_roster=a$privacy_roster,dataset_context=context),auto_unbox=TRUE)))
  local_mocked_bindings(get_generation=function(...)generation,.package='dsImaging')
  reopened<-dsImaging:::.resolve_ds_from_generation('generation',a$dataset_id)
  expect_equal(reopened$collection_snapshot$seal,a$collection_seal)
  index<-dsImaging:::.validated_mask_hash_index(a$backend,a$manifest,'masks',required=TRUE)
  expect_equal(index$sample_id,'image-p1')
  expect_equal(dsImaging:::.existing_mask_hashes(a,a$manifest,
    list(provider='existing_mask_asset',mask_asset='masks'))[[index$sample_id]],index$content_hash)
  map<-dsImaging:::.imaging_worker_collection_map(a,dsImaging:::.imaging_worker_manifest(a,'masks'))
  expect_equal(map$records_by_asset$masks[[1]]$sample_id,'image-p1')
  revoked<-file.path(dsImaging:::.collection_location(f$uri)$collection_root,'revoked','r-one.json')
  dir.create(dirname(revoked));writeLines('{}',revoked)
  expect_null(dsImaging:::.resolve_ds_from_generation('generation',a$dataset_id))
})

test_that('S3 generation state resolves credentials only from the active Resource session', {
  f<-write_contract_collection(withr::local_tempdir())
  env<-contract_session(f)
  a<-dsImaging:::.authorized_imaging_dataset('img',owner_env=env)
  resource<-resourcer::newResource('images',f$resource$url,identity='access',secret='private-secret')
  a$backend<-storage_backend('s3',list(resource=resource,endpoint='https://s3.institution.example'))
  state<-dsImaging:::.imaging_session_state(env)
  handles<-state$handles
  handles[[a$handle_capability]]$handle$backend<-a$backend
  context<-dsImaging:::.dataset_context_from_resolved(a,a$manifest,a$privacy_roster)
  expect_false(grepl('private-secret|access_key|credentials_ref|resource',
    as.character(jsonlite::toJSON(context,auto_unbox=TRUE)),fixed=FALSE))
  resolve<-function(owner_env) dsImaging:::.collection_generation_backend(context)
  expect_identical(resolve(env)$config$resource$secret,'private-secret')
  expect_null(resolve(new.env(parent=emptyenv())))
  handles[[a$handle_capability]]<-NULL
  expect_null(resolve(env))
})
