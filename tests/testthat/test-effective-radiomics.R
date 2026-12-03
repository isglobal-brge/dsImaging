test_that("effective settings apply all validated overrides and preserve sequences", {
  profile <- list(name = "demo_ct_firstorder_v1", bin_width = 50,
    normalize = TRUE, force2D = TRUE, resampled_spacing = c(1, 1, 2),
    feature_classes = c("firstorder", "glrlm"), image_types = c("Original", "Square"),
    selected_features = "original_firstorder_Energy")
  effective <- dsImaging:::.effective_radiomics_profile(profile)
  parsed <- jsonlite::fromJSON(effective$json, simplifyVector = FALSE)
  expect_identical(parsed$pyradiomics$setting$binWidth, 50L)
  expect_true(parsed$pyradiomics$setting$normalize)
  expect_true(parsed$pyradiomics$setting$force2D)
  expect_equal(unlist(parsed$pyradiomics$setting$resampledPixelSpacing), c(1, 1, 2))
  expect_named(parsed$pyradiomics$featureClass, c("firstorder", "glrlm"))
  expect_named(parsed$pyradiomics$imageType, c("Original", "Square"))
  expect_identical(parsed$selected_features, list("original_firstorder_Energy"))
  expect_null(effective$settings_file)
  expect_match(effective$effective_settings_hash, "^[0-9a-f]{64}$")
  expect_identical(effective$effective_settings_hash,
    digest::digest(charToRaw(effective$json), algo = "sha256", serialize = FALSE))
  expect_identical(effective$effective_settings_hash,
    dsImaging:::.effective_radiomics_profile(rev(profile))$effective_settings_hash)
  expect_error(dsImaging:::.imaging_profile_spec(list(
    name = "demo_ct_firstorder_v1", resampled_spacing = c(1, 2))), "three positive")
})

test_that("analyst overrides cannot be shadowed by administrator filter options", {
  root <- withr::local_tempdir()
  dir.create(file.path(root, "profiles"))
  withr::local_options(list(dsimaging.analysis.home = root))
  yaml::write_yaml(list(setting = list(binCount = 8, binWidth = 25),
    imageType = list(Original = list(binWidth = 10, binCount = 3, force2D = FALSE)),
    featureClass = list(firstorder = NULL)), file.path(root, "profiles", "shadow.yaml"))
  effective <- dsImaging:::.effective_radiomics_profile(list(name = "shadow",
    bin_width = 50, force2D = TRUE))$document$pyradiomics
  expect_null(effective$setting$binCount)
  expect_identical(effective$setting$binWidth, 50)
  expect_length(effective$imageType$Original, 0)
})

test_that("administrator profiles are frozen and verified for queued generations", {
  root <- withr::local_tempdir()
  dir.create(file.path(root, "profiles"))
  withr::local_options(list(dsimaging.analysis.home = root))
  testthat::local_mocked_bindings(.validate_radiomics_settings_file = function(...) TRUE,
    .package = "dsImaging")
  path <- file.path(root, "profiles", "custom.yaml")
  base <- read_radiomics_profile("demo_ct_firstorder_v1")
  yaml::write_yaml(base, path)
  profile <- list(name = "custom")
  frozen <- dsImaging:::.effective_radiomics_profile(profile, snapshot = TRUE)
  snapshot <- dsImaging:::.radiomics_snapshot_config(frozen)
  spec <- list(profile = profile, profile_snapshot = snapshot,
    profile_signature = frozen$effective_settings_hash)
  base$setting$binWidth <- 50
  yaml::write_yaml(base, path)
  changed <- dsImaging:::.effective_radiomics_profile(profile)
  expect_false(identical(frozen$effective_settings_hash, changed$effective_settings_hash))
  expect_identical(dsImaging:::.generation_profile_signature(spec, profile),
    frozen$effective_settings_hash)
  unlink(path)
  expect_identical(dsImaging:::.generation_profile_signature(spec, profile),
    frozen$effective_settings_hash)
  Sys.chmod(frozen$settings_file, "0640")
  writeLines("{}", frozen$settings_file)
  expect_error(dsImaging:::.generation_profile_signature(spec, profile), "no longer matches")
  expect_error(dsImaging:::.generation_profile_signature(list(), profile), "Legacy radiomics")
})

test_that("effective public hashes include output selection and exclude private locations", {
  base <- list(name = "demo_ct_firstorder_v1")
  profile_name <- base$name
  first <- imagingDescribeProfileDS(profile_name)
  next_profile <- c(base, list(bin_width = 50))
  encoded <- dsImaging:::.dsr_encode(next_profile)
  second <- imagingDescribeProfileDS(profile_name, encoded)
  expect_false(identical(first$effective_settings_hash, second$effective_settings_hash))
  selected <- dsImaging:::.effective_radiomics_profile(c(base,
    list(selected_features = "original_firstorder_Energy")))
  expect_false(identical(first$effective_settings_hash, selected$effective_settings_hash))
  expect_named(first, c("name", "feature_classes", "image_types", "schema_version",
    "effective_settings_hash"))
  expect_false(any(grepl("/|\\\\", unlist(first))))
})

test_that("voxel profiles are reinstated and their controls are sealed", {
  expect_true("voxel_map_firstorder_v1" %in% list_radiomics_profiles())
  base <- dsImaging:::.effective_radiomics_profile(list(name = "voxel_map_firstorder_v1"))
  expect_true(base$document$voxel_based)
  expect_equal(base$document$pyradiomics$voxelSetting$kernelRadius, 2)
  changed <- dsImaging:::.effective_radiomics_profile(list(name = "voxel_map_firstorder_v1",
    kernel_radius = 1, masked_kernel = FALSE, init_value = "nan", voxel_batch = 7L))
  expect_false(identical(base$effective_settings_hash, changed$effective_settings_hash))
  expect_identical(changed$document$pyradiomics$voxelSetting$initValue, "nan")
  expect_error(dsImaging:::.effective_radiomics_profile(list(name = "demo_ct_firstorder_v1",
    kernel_radius = 1)), "invalid")
})

test_that("effective extraction matches independent PyRadiomics with sensitive overrides", {
  python <- Sys.getenv("DSIMAGING_TEST_PYTHON", "")
  skip_if(!nzchar(python), "Set DSIMAGING_TEST_PYTHON to select the required radiomics integration environment")
  expect_true(file.exists(python), info = "Configured integration interpreter must exist")
  root <- withr::local_tempdir()
  base <- list(name = "demo_ct_firstorder_v1", feature_classes = c("firstorder", "glrlm"))
  profiles <- list(width25 = base, width50 = c(base, list(bin_width = 50)),
    normalized = c(base, list(normalize = TRUE)),
    resampled = c(base, list(resampled_spacing = c(1, 1, 1))),
    force2d = c(base, list(force2D = TRUE)),
    filtered = c(base, list(image_types = c("Original", "Square"))),
    selected = c(base, list(selected_features = c("original_firstorder_Energy",
      "original_glrlm_GrayLevelNonUniformity"))),
    class_selection = list(name = "demo_ct_firstorder_v1", feature_classes = "glcm"))
  cases <- lapply(names(profiles), function(name) {
    effective <- dsImaging:::.effective_radiomics_profile(profiles[[name]])
    path <- file.path(root, paste0(name, ".json"))
    writeBin(charToRaw(effective$json), path)
    list(name = name, path = path, sha256 = effective$effective_settings_hash)
  })
  cases_path <- file.path(root, "cases.json")
  jsonlite::write_json(cases, cases_path, auto_unbox = TRUE)
  python_dir <- system.file("python", package = "dsImaging")
  fixture <- testthat::test_path("fixtures", "radiomics_effective_parity.py")
  result <- processx::run(python, c(fixture, "--python-dir", python_dir,
    "--cases", cases_path), error_on_status = FALSE, timeout = 180000)
  expect_equal(result$status, 0L, info = paste(result$stdout, result$stderr))
  if (result$status != 0L) stop("Required independent radiomics parity check failed.")
  evidence <- jsonlite::fromJSON(result$stdout, simplifyVector = FALSE)
  expect_length(evidence$cases, 8L)
  expect_true(evidence$tamper_rejected)
  expect_true(all(vapply(evidence$cases, function(x) x$max_absolute_error <= 1e-12,
    logical(1))))
  evidence_path <- Sys.getenv("DSIMAGING_PARITY_EVIDENCE", "")
  if (nzchar(evidence_path)) writeLines(result$stdout, evidence_path)
})

test_that("every advertised scalar profile passes the official PyRadiomics schema", {
  python <- Sys.getenv("DSIMAGING_TEST_PYTHON", "")
  skip_if(!nzchar(python), "Set DSIMAGING_TEST_PYTHON to select the required radiomics integration environment")
  testthat::local_mocked_bindings(.imaging_capability_python = function(...) python,
    .package = "dsImaging")
  root <- withr::local_tempdir()
  withr::local_options(list(dsimaging.analysis.home = root))
  for (name in list_radiomics_profiles()) {
    effective <- dsImaging:::.effective_radiomics_profile(list(name = name), snapshot = TRUE)
    expect_true(file.exists(effective$settings_file), info = name)
    expect_identical(digest::digest(file = effective$settings_file, algo = "sha256"),
      effective$effective_settings_hash, info = name)
  }
  dir.create(file.path(root, "profiles"))
  yaml::write_yaml(list(setting = list(not_a_setting = 1),
    imageType = list(Original = list()), featureClass = list(firstorder = NULL)),
    file.path(root, "profiles", "invalid.yaml"))
  expect_error(dsImaging:::.effective_radiomics_profile(list(name = "invalid"),
    snapshot = TRUE), "could not be validated or persisted")
})

test_that("profile parsing and snapshot failures do not expose administrator paths", {
  root <- withr::local_tempdir(pattern = "private-profile-")
  dir.create(file.path(root, "profiles"))
  withr::local_options(list(dsimaging.analysis.home = root))
  writeLines("setting: [", file.path(root, "profiles", "broken.yaml"))
  error <- tryCatch(dsImaging:::.effective_radiomics_profile(list(name = "broken")),
    error = identity)
  expect_identical(conditionMessage(error), "Radiomics profile is unavailable or invalid.")
  testthat::local_mocked_bindings(.snapshot_effective_radiomics = function(...)
    stop(paste("Cannot write private snapshot:", root)), .package = "dsImaging")
  error <- tryCatch(dsImaging:::.effective_radiomics_profile(
    list(name = "demo_ct_firstorder_v1"), snapshot = TRUE), error = identity)
  expect_identical(conditionMessage(error),
    "Effective radiomics profile could not be validated or persisted.")
})

test_that("container-only profile validation uses the prepared offline digest", {
  path <- tempfile(fileext = ".json")
  withr::defer(unlink(path))
  writeLines('{"pyradiomics":{"setting":{},"imageType":{"Original":{}},"featureClass":{"firstorder":null}}}', path)
  digest <- paste0("registry.test/radiomics@sha256:", strrep("a", 64))
  receipt <- list(container = digest, container_runtime = "docker")
  testthat::local_mocked_bindings(
    .imaging_capability_receipt = function(...) receipt,
    .imaging_capability_python = function(...) stop("Host Python must not be resolved"),
    .package = "dsImaging")
  invoked <- NULL
  testthat::local_mocked_bindings(run = function(command, args, stdin,
      timeout, ...) {
    invoked <<- list(command = command, args = args, stdin = stdin, timeout = timeout)
    list(status = 0L)
  }, .package = "processx")
  expect_invisible(dsImaging:::.validate_radiomics_settings_file(path))
  expect_identical(invoked$command, "docker")
  expect_true(all(c("--pull=never", "--network=none", "--read-only", "--interactive",
    "--entrypoint", digest, "-B") %in% invoked$args))
  expect_false(any(grepl(path, invoked$args, fixed = TRUE)))
  expect_identical(invoked$stdin, path)
  expect_identical(invoked$timeout, 30000)
  receipt$container_runtime <- "podman"
  expect_invisible(dsImaging:::.validate_radiomics_settings_file(path))
  expect_identical(invoked$command, "podman")
  receipt$container <- "registry.test/radiomics:latest"
  expect_error(dsImaging:::.validate_radiomics_settings_file(path), "immutable container")
})

test_that("container schema failures have no host fallback and redact diagnostics", {
  receipt <- list(container = paste0("registry.test/radiomics@sha256:", strrep("a", 64)),
    container_runtime = "docker")
  testthat::local_mocked_bindings(
    .imaging_capability_receipt = function(...) receipt,
    .imaging_capability_python = function(...) stop("Host Python must not be resolved"),
    .package = "dsImaging")
  testthat::local_mocked_bindings(run = function(...)
    stop("Private container/runtime details"), .package = "processx")
  expect_error(dsImaging:::.validate_radiomics_settings_file("unused.json"),
    "Effective radiomics profile failed PyRadiomics schema validation.", fixed = TRUE)
})
