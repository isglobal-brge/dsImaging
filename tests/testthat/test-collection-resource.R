test_that('manager settings yield pinned Resources without registry or URL secrets', {
  f<-write_contract_collection(withr::local_tempdir())
  expect_match(f$resource$url,'imaging+collection://fixture?',fixed=TRUE)
  expect_s3_class(ImagingDatasetResourceClient$new(f$resource),'ImagingDatasetResourceClient')
  p<-f$settings
  p$manifest_uri<-'s3://test-bucket/collections/fixture/revisions/r-one/manifest.yaml'
  p$s3<-list(endpoint='https://s3.institution.example',region='eu-west-1',addressing_style='virtual')
  r<-imaging_collection_resource(p,identity='access',secret='{"secret_access_key":"secret","session_token":"token"}')
  s<-dsImaging:::.collection_resource_selector(r$url)
  expect_equal(s$parsed$params$region,'eu-west-1')
  expect_equal(s$parsed$params$addressing_style,'virtual')
  expect_false(grepl('secret|access|token',r$url))
  expect_error(dsImaging:::.collection_resource_selector(paste0(r$url,'&session_token=token')),'Invalid')
  expect_error(dsImaging:::.collection_resource_selector(paste0(r$url,'&revision=r-two')),'Invalid')
  p$s3<-NULL
  p$resource<-list(url='https://armadillo.example/storage/marker',format='dsimaging-dataset:fixture')
  p$registry<-list(schema_version=1L,fixture=list(manifest_uri=p$manifest_uri,
    endpoint='https://s3.institution.example',region='eu-west-1'))
  selector<-dsImaging:::.collection_resource_selector(imaging_collection_resource(p)$url)
  expect_equal(selector$parsed$params$endpoint,'https://s3.institution.example')
  expect_equal(selector$parsed$params$region,'eu-west-1')
})

test_that('Armadillo uses its internal JWT only to obtain the protected Resource', {
  f<-write_contract_collection(withr::local_tempdir())
  observed<-new.env()
  body<-as.character(jsonlite::toJSON(unclass(f$resource),auto_unbox=TRUE,null='null'))
  local_mocked_bindings(GET=function(url,...) {
    observed$args<-list(...)
    structure(list(status_code=200L,url=url,headers=list('content-type'='application/json'),
      content=charToRaw(body)),class='response')
  },.package='httr')
  outer<-resourcer::newResource('images','https://armadillo.example/storage/projects/test/rawfiles/images.json',
    secret='internal-resource-jwt',format='dsimaging-collection:1')
  expect_true(ImagingDatasetResourceResolver$new()$isFor(outer))
  client<-ImagingDatasetResourceClient$new(outer)
  expect_equal(client$getDatasetId(),'r-one')
  expect_equal(unname(observed$args[[1]]$headers[['Authorization']]),'Bearer internal-resource-jwt')
  expect_false(grepl('internal-resource-jwt',paste(unlist(client$getResource()),collapse='')))
  body<-'{"name":"images","url":"file:///etc/passwd"}'
  expect_error(ImagingDatasetResourceClient$new(outer),'Resource is unavailable')
})

test_that('the optional filesystem allowlist and manifest hash bind admission', {
  f<-write_contract_collection(withr::local_tempdir())
  withr::local_options(list(dsimaging.allowed_roots=withr::local_tempdir()))
  expect_error(ImagingDatasetResourceClient$new(f$resource),'integrity')
  withr::local_options(list(dsimaging.allowed_roots=NULL))
  f$settings$manifest_sha256<-strrep('a',64)
  expect_error(ImagingDatasetResourceClient$new(imaging_collection_resource(f$settings)),'integrity')
})

test_that('backend file ranges are exact and invalid ranges fail', {
  f<-withr::local_tempfile();d<-withr::local_tempfile()
  writeBin(charToRaw('0123456789'),f)
  backend_get_file(storage_backend('file'),f,d,byte_range=c(2,5))
  expect_identical(rawToChar(readBin(d,'raw',n=20)),'2345')
  expect_error(backend_get_file(storage_backend('file'),f,d,byte_range=c(5,2)),'range')
  expect_error(backend_get_file(storage_backend('file'),f,f,overwrite=TRUE,byte_range=c(1,2)),'range')
})
