# Administrator-only Resource preparation. Paste manager settings into settings.
# Write this descriptor to a protected Armadillo rawfile and register that
# rawfile as a Resource with format = "dsimaging-collection:1". Give analysts
# Resource-use permission, never rawfile download permission for a secret-bearing
# descriptor. Armadillo's JWT is used only to fetch this protected descriptor.
collection_resource_json <- function(settings, identity = NULL, secret = NULL) {
  resource <- dsImaging::imaging_collection_resource(settings, identity, secret)
  jsonlite::toJSON(unclass(resource), auto_unbox = TRUE, null = "null")
}
