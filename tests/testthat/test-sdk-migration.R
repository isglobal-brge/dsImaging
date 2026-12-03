sdk_test_output <- function(root, value = 2) {
  dir.create(root, recursive = TRUE, showWarnings = FALSE)
  utils::write.csv(data.frame(sample_id = "case_a", value = value),
    file.path(root, "features.csv"), row.names = FALSE)
  script <- tempfile(fileext = ".py")
  on.exit(unlink(script), add = TRUE)
  writeLines(c("import sys", "from pathlib import Path",
    "from dsimaging_request import write_inventory",
    "write_inventory(Path(sys.argv[1]), 'dsimaging_qc_metrics')"), script)
  python <- Sys.which("python3")
  skip_if(!nzchar(python), "Python standard library unavailable")
  result <- processx::run(python, c(script, root), error_on_status = FALSE,
    env = c(PYTHONPATH = system.file("python", package = "dsImaging")))
  expect_identical(result$status, 0L)
  contracts <- dsImaging:::.imaging_sdk_output_contract()
  lapply(contracts, function(contract) {
    path <- file.path(root, contract$file)
    list(path = path, kind = contract$kind, schema = contract$schema,
      sha256 = digest::digest(file = path, algo = "sha256"))
  })
}

test_that("runtime identity is independent of Python import caches", {
  root <- withr::local_tempdir()
  source <- file.path(root, "installed-python"); dir.create(source)
  dir.create(file.path(source, "__pycache__"))
  writeLines("print('static runner')", file.path(source, "runner.py"))
  cache <- file.path(source, "__pycache__", "runner.cpython-311.pyc")
  writeBin(charToRaw("first cache"), cache)
  stable <- dsImaging:::.stable_imaging_package_dir
  environment(stable) <- list2env(list(system.file = function(...) source),
    parent = environment(stable))
  withr::local_options(list(dsimaging.analysis.home = file.path(root, "home")))
  before <- stable("python")
  writeBin(charToRaw("changed cache"), cache)
  expect_identical(stable("python"), before)
  expect_identical(list.files(before), "runner.py")
})

test_that("SDK runner schemas reject unsafe scalar values and have explicit files", {
  root <- withr::local_tempdir()
  withr::local_options(list(dsimaging.analysis.home = root))
  runner <- dsImaging:::.imaging_sdk_runner("ct_lung_threshold")
  expect_identical(runner$protocol, "request_v1")
  expect_setequal(names(runner$outputs), c("inventory", "payload"))
  expect_false(any(grepl("DSHPC_CFG|credentials|worker_context", unlist(runner))))
  input <- file.path(root, "synthetic.tar"); writeBin(charToRaw("synthetic"), input)
  artifact <- list(cohort = dsHPC::ds_input_file(input, "imaging_cohort"))
  expect_error(dsHPC::ds_test_runner(runner, list(threshold = Inf), artifact,
    execute = function(...) NULL), "Non-finite")
  expect_error(dsHPC::ds_test_runner(runner, list(min_voxels = 0), artifact,
    execute = function(...) NULL), "outside")
  expect_error(dsHPC::ds_test_runner(runner, list(untrusted_path = "/tmp/private"), artifact,
    execute = function(...) NULL), "does not allow|Unknown|unknown")
  expect_error(dsHPC::ds_test_runner(runner, list(threshold = -300), artifact,
    execute = function(request, output_dir) {
      jsonlite::write_json(list(schema_version = 1L), file.path(output_dir, "dsimaging_inventory.json"))
    }), "Required runner output")
})

test_that("SDK cohort staging copies only explicit inputs and pins profile bytes", {
  root <- withr::local_tempdir()
  withr::local_options(list(dsimaging.analysis.home = root))
  image <- file.path(root, "private-patient-source.nii")
  settings <- file.path(root, "settings.json")
  writeBin(as.raw(1:10), image); writeLines('{"setting": 1}', settings)
  checksum <- digest::digest(file = settings, algo = "sha256")
  artifact <- dsImaging:::.imaging_sdk_cohort(list(image = image, sample_id = "private_case",
    settings_file = settings, settings_sha256 = checksum, selected_features = c("f1", "f2")))
  unpacked <- file.path(root, "unpacked"); dir.create(unpacked)
  utils::untar(artifact$path, exdir = unpacked)
  payload <- jsonlite::fromJSON(file.path(unpacked, "context.json"), simplifyVector = FALSE)
  expect_identical(payload$config$image, "@bundle/image.nii")
  expect_identical(payload$config$selected_features, list("f1", "f2"))
  expect_false(grepl(root, paste(readLines(file.path(unpacked, "context.json")), collapse = ""), fixed = TRUE))
  expect_identical(digest::digest(file = file.path(unpacked, "settings_file.json"), algo = "sha256"), checksum)
  expect_error(dsImaging:::.imaging_sdk_cohort(list(image = image,
    settings_file = settings, settings_sha256 = strrep("f", 64))), "checksum")
})

test_that("request context overrides inherited legacy configuration", {
  python <- Sys.which("python3")
  skip_if(!nzchar(python))
  root <- withr::local_tempdir()
  script <- file.path(root, "test.py")
  writeLines(c("from dsimaging_utils import cfg, install_request, worker_context",
    "install_request({'threshold': -320}, {'safe': True}, '/private/request')",
    "assert cfg('threshold') == -320",
    "assert cfg('image') is None",
    "assert worker_context() == {'safe': True}"), script)
  result <- processx::run(python, script, error_on_status = FALSE,
    env = c(PYTHONPATH = system.file("python", package = "dsImaging"),
      DSHPC_CFG_THRESHOLD = "999", DSHPC_CFG_IMAGE = "/other/patient"))
  expect_identical(result$status, 0L)
})

test_that("SDK cohorts retain array types for one asset and one patient", {
  root <- withr::local_tempdir()
  withr::local_options(list(dsimaging.analysis.home = root))
  image <- file.path(root, "image.nii")
  writeBin(as.raw(1:10), image)
  context_file <- file.path(root, "context.yaml")
  record <- list(sample_id = "case", source_kind = "single_file", uri = image,
    content_hash = digest::digest(file = image, algo = "sha256"), size = 10)
  yaml::write_yaml(list(context_id = "test", manifest = list(dataset_id = "test",
    assets = list(images = list(uri = root)), .dsimaging_privacy_roster = list(
      sample_ids = "case", privacy_ids = "patient", privacy_units = "patient",
      unit_multiplicity = 1L)), collection_map = list(version = 1L,
      asset_names = "images", records_by_asset = list(images = list(record)))), context_file)
  testthat::local_mocked_bindings(
    .imaging_worker_context_file = function(...) context_file,
    resolve_dataset = function(...) list(backend = list(type = "file")),
    .stage_backend_file_for_job = function(...) image, .package = "dsImaging")
  artifact <- dsImaging:::.imaging_sdk_cohort(list(dataset_id = "test", worker_context = context_file))
  unpacked <- file.path(root, "unpacked"); dir.create(unpacked)
  utils::untar(artifact$path, exdir = unpacked)
  context <- jsonlite::fromJSON(file.path(unpacked, "context.json"), simplifyVector = FALSE)$context
  expect_identical(context$collection_map$asset_names, list("images"))
  expect_identical(context$manifest$.dsimaging_privacy_roster$sample_ids, list("case"))
  expect_identical(context$manifest$.dsimaging_privacy_roster$privacy_ids, list("patient"))
  expect_length(context$collection_map$records_by_asset$images, 1L)
})

test_that("request bridge accepts the SDK's serialized empty parameter map", {
  python <- Sys.which("python3")
  skip_if(!nzchar(python))
  root <- withr::local_tempdir()
  script <- file.path(root, "test.py")
  writeLines(c("import io, json, sys, tarfile, types", "from pathlib import Path",
    "import dsimaging_request as bridge", "root = Path(sys.argv[1])",
    "cohort = root / 'cohort.tar'", "body = json.dumps({'schema_version': 1, 'config': {}}).encode()",
    "with tarfile.open(cohort, 'w', format=tarfile.USTAR_FORMAT) as archive:",
    "    entry = tarfile.TarInfo('context.json'); entry.size = len(body)",
    "    archive.addfile(entry, io.BytesIO(body))",
    "request = root / 'request.json'", "output = root / 'output'",
    "request.write_text(json.dumps({'schema_version': 1, 'params': [], 'inputs': {'cohort': {'kind': 'imaging_cohort', 'path': str(cohort)}}}))",
    "def run():", "    (output / 'features.csv').write_text('sample_id,value\\na,1\\n')",
    "bridge.importlib.import_module = lambda name: types.SimpleNamespace(main=run)",
    "sys.argv = ['bridge', '--module', 'dsimaging_qc_metrics', '--request', str(request), '--output', str(output)]",
    "bridge.main()", "assert (output / 'dsimaging_payload.tar').is_file()",
    "assert json.loads((output / 'dsimaging_inventory.json').read_text())['files'][0]['file'] == 'features.csv'"), script)
  result <- processx::run(python, c(script, root), error_on_status = FALSE,
    env = c(PYTHONPATH = system.file("python", package = "dsImaging")))
  expect_identical(result$status, 0L, info = result$stderr)
})

test_that("v2 validation is separate and publication keys make commits idempotent", {
  root <- withr::local_tempdir()
  dbpath <- file.path(root, "assets.sqlite")
  withr::local_options(list(dsimaging.analysis.home = root, dsimaging.asset_db = dbpath))
  outputs <- sdk_test_output(file.path(root, "output"))
  context <- list(schema_version = 2L, provider = "dsImaging", job_id = "job_test",
    publication_key = strrep("a", 64), provenance = strrep("f", 64), metadata = list(
      owner_id = "owner", visibility = "global", domain_step = list(
        publish_kind = "imaging_asset", runner = "imaging_qc_metrics",
        dataset_id = "study", asset_type = "qc_table", config = list(),
        tracking_output = TRUE, derivation_hash = strrep("b", 64))))
  checked <- 0L
  tracked <- list()
  testthat::local_mocked_bindings(.assert_publishable_imaging_feature_asset = function(...) {
    checked <<- checked + 1L
    strrep("c", 64)
  }, .imaging_tracking_publish_job_asset = function(job_id, reference) {
    tracked[[length(tracked) + 1L]] <<- list(job_id = job_id, reference = reference)
    invisible(reference)
  }, .package = "dsImaging")
  expect_true(dsImaging:::.imaging_v2_validate(context, outputs))
  expect_identical(checked, 1L)
  expect_false(file.exists(dbpath))
  first <- dsImaging:::.imaging_v2_commit(context, outputs)
  second <- dsImaging:::.imaging_v2_commit(context, outputs)
  expect_s3_class(first, "dshpc_publication")
  expect_identical(first, second)
  expect_length(tracked, 2L)
  expect_identical(tracked[[1L]], tracked[[2L]])
  db <- dsImaging:::.asset_db_connect()
  expect_identical(nrow(DBI::dbGetQuery(db, "SELECT * FROM assets")), 1L)
  expect_identical(nrow(DBI::dbGetQuery(db, "SELECT * FROM sdk_publications")), 1L)
  dsImaging:::.asset_db_close(db)
  changed <- sdk_test_output(file.path(root, "changed"), value = 3)
  expect_error(dsImaging:::.imaging_v2_commit(context, changed), "reused for changed output")
  view <- dsImaging:::.imaging_inventory_root(context, outputs)
  writeLines("changed", file.path(view, "features.csv"))
  expect_error(dsImaging:::.imaging_v2_validate(context, outputs), "checksum")
})

test_that("typed publication refuses tar links and unknown members", {
  root <- withr::local_tempdir()
  withr::local_options(list(dsimaging.analysis.home = root))
  outputs <- sdk_test_output(file.path(root, "output"))
  context <- list(metadata = list(domain_step = list(runner = "imaging_qc_metrics")))
  python <- Sys.which("python3")
  script <- file.path(root, "malicious.py")
  writeLines(c("import sys, tarfile", "info = tarfile.TarInfo('features.csv')",
    "info.type = tarfile.SYMTYPE", "info.linkname = '../../outside'",
    "with tarfile.open(sys.argv[1], 'w', format=tarfile.USTAR_FORMAT) as archive: archive.addfile(info)"), script)
  result <- processx::run(python, c(script, outputs$payload$path))
  outputs$payload$sha256 <- digest::digest(file = outputs$payload$path, algo = "sha256")
  expect_error(dsImaging:::.imaging_inventory_root(context, outputs), "unsafe entry")
  expect_false(file.exists(file.path(root, "outside")))
})

test_that("segmentation manifests survive signed archive relocation and reject escaping paths", {
  python <- Sys.getenv("DSIMAGING_TEST_PYTHON", "")
  skip_if(!nzchar(python), "Set DSIMAGING_TEST_PYTHON for the request archive test")
  root <- withr::local_tempdir()
  script <- file.path(root, "relocate.py")
  writeLines(c("import sys,json,tempfile", "from pathlib import Path",
    "sys.path.insert(0,sys.argv[1])", "import dsimaging_request as bridge, dsimaging_extract as extract",
    "root=Path(sys.argv[2]); old=root/'old'; old.mkdir(); (old/'mask.nii.gz').write_bytes(b'test')",
    "manifest={'samples':{'case':{'primary_mask':str(old/'mask.nii.gz'),'mask_files':[str(old/'mask.nii.gz')]}}}",
    "(old/'seg_manifest.json').write_text(json.dumps(manifest))",
    "bridge.write_inventory(old,'dsimaging_seg_ct_threshold')",
    "new=root/'new'; new.mkdir(); bridge.unpack_cohort(old/'dsimaging_payload.tar',new)",
    "assert extract._find_mask_from_manifest(str(new),'case') == str(new/'mask.nii.gz')",
    "outside=root/'private.nii.gz'; outside.write_bytes(b'private')",
    "manifest['samples']['case']['primary_mask']=str(outside)",
    "(new/'seg_manifest.json').write_text(json.dumps(manifest))",
    "assert extract._find_mask_from_manifest(str(new),'case') is None",
    "try: bridge.write_inventory(new,'dsimaging_seg_ct_threshold')",
    "except ValueError: pass", "else: raise AssertionError('escaping segmentation path accepted')"), script)
  result <- processx::run(python, c("-B", script, system.file("python", package = "dsImaging"), root),
    error_on_status = FALSE, timeout = 30000)
  expect_equal(result$status, 0L, info = result$stderr)
})
