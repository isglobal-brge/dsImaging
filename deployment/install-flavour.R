release <- jsonlite::fromJSON('/opt/dsimaging-release/release.json', simplifyVector = FALSE)
flavours <- jsonlite::fromJSON('/opt/dsimaging-release/flavours.json', simplifyVector = FALSE)
platform <- Sys.getenv('PLATFORM')
flavour <- Sys.getenv('FLAVOUR')
base <- Sys.getenv('PLATFORM_BASE')
service_user <- Sys.getenv('SERVICE_USER')
stopifnot(nzchar(service_user), !service_user %in% c('root', '0', '0:0'))
stopifnot(platform %in% c('rock', 'armadillo'), flavour %in% names(flavours$flavours),
  grepl('@sha256:[a-f0-9]{64}$', base), identical(base, release$platform_bases[[platform]]))
for (package in names(release$sources)) {
  source <- release$sources[[package]]
  path <- file.path('/opt/dsimaging-release', source$archive)
  stopifnot(grepl('^[a-f0-9]{40}$', source$commit),
    identical(digest::digest(path, file = TRUE, algo = 'sha256'), source$sha256))
}
needed <- unlist(flavours$flavours[[flavour]]$optional_R, use.names = FALSE)
missing <- needed[!vapply(needed, requireNamespace, logical(1), quietly = TRUE)]
if (length(missing)) stop('Pinned platform base lacks selected R dependencies: ', paste(missing, collapse = ', '))
if ('paws.storage' %in% needed &&
    (utils::packageVersion('paws.storage') < '0.11.0' ||
     utils::packageVersion('paws.common') < '0.9.0'))
  stop('S3 profiles require paws.storage >= 0.11.0 and paws.common >= 0.9.0')
archive <- file.path('/opt/dsimaging-release', release$sources$dsImaging$archive)
status <- system2(file.path(R.home('bin'), 'R'), c('CMD', 'INSTALL', shQuote(archive)))
if (!identical(status, 0L)) stop('Source installation failed')
if (flavour %in% c('radiomics-cpu', 'segmentation-gpu')) {
  capability <- if (flavour == 'radiomics-cpu') 'radiomics-cpu' else 'segmentation-gpu'
  root <- file.path('/opt/dsimaging-runtime/venvs', capability)
  stopifnot(!dir.exists(root))
  stopifnot(system2('/usr/bin/python3.11', c('-m', 'venv', root)) == 0L)
  python <- file.path(root, 'bin', 'python')
  lock_name <- if (capability == 'radiomics-cpu') 'radiomics-cpu' else 'segmentation-monai-cuda124'
  for (name in c('build', lock_name)) {
    lock <- system.file('capabilities', 'locks', paste0(name, '.txt'), package = 'dsImaging')
    stopifnot(system2(python, c('-m', 'pip', 'install', '--no-index', '--no-cache-dir',
      '--find-links', '/opt/dsimaging-wheelhouse', '--require-hashes', '--no-build-isolation',
      '-r', shQuote(lock))) == 0L)
  }
  # Build validation does not enable a site or write service-owned state.
  # CUDA validation requires a passed-through device and is done on deploy.
  if (capability == 'radiomics-cpu') {
    config <- dsImaging:::.imaging_capability_manifest(capability)
    probe <- dsImaging:::.imaging_validate_capability(config, python)
    stopifnot(isTRUE(probe$validated))
    jsonlite::write_json(probe$identity, '/opt/dsimaging-release/radiomics-runtime.json',
      auto_unbox = TRUE, pretty = TRUE)
  }
}
# This records package bytes, not compressed image size or the base image.
writeLines(capture.output(print(utils::installed.packages()[, c('Package','Version')])),
  '/opt/dsimaging-release/R-inventory.txt')
