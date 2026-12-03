write_contract_collection <- function(root, mutate = identity) {
  fixture <- readLines(test_path('fixtures', 'collection-contract.json'), warn = FALSE)
  fixture <- gsub('@ROOT@', root, fixture, fixed = TRUE)
  fixture <- jsonlite::fromJSON(fixture, simplifyVector = FALSE)
  for (path in names(fixture$file_contents)) {
    dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
    writeBin(charToRaw(fixture$file_contents[[path]]), path)
  }
  manifest <- mutate(fixture$manifest)
  uri <- fixture$manifest$collection_uri
  jsonlite::write_json(manifest, uri, auto_unbox = TRUE, null = 'null', digits = NA)
  release <- file.path(dirname(dirname(dirname(uri))), 'releases', 'r-one.json')
  dir.create(dirname(release), showWarnings = FALSE)
  jsonlite::write_json(list(revision='r-one',manifest_sha256=digest::digest(file=uri,algo='sha256')),
    release, auto_unbox=TRUE)
  settings <- list(collection_id='fixture',revision='r-one',manifest_uri=sub('collection.json$','resource.yaml',uri),resource=list(name='images'))
  list(manifest=manifest,uri=uri,settings=settings,resource=imaging_collection_resource(settings))
}
contract_session <- function(fixture) {
  env <- new.env(parent=globalenv())
  client <- ImagingDatasetResourceClient$new(fixture$resource)
  handle <- dsImaging:::.imaging_handle_from_resource_client(client,'resource')
  env$img <- dsImaging:::.register_imaging_handle(handle,env)
  env$imagingReferenceDS <- dsImaging::imagingReferenceDS
  env
}
