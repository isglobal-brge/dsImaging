test_that("all voxel options and explicit PyRadiomics sections are validated", {
  base <- list(name = "voxel_map_firstorder_v1")
  for (extra in list(list(kernel_radius = 0), list(kernel_radius = 2.5),
    list(voxel_batch = -1), list(masked_kernel = 1), list(init_value = Inf),
    list(parameters = list(voxelSetting = list(unknown = 3))),
    list(parameters = list(featureClass = list(shape = "Volume"))))) {
    expect_error(dsImaging:::.effective_radiomics_profile(c(base, extra)))
  }
  withr::local_options(list(dsimaging.voxel.limits = list(kernel_radius = 3,
    voxel_batch = 32, output_bytes = 12 * 1024^3)))
  expect_equal(dsImaging:::.imaging_voxel_limits()$output_bytes, 12 * 1024^3)
  expect_error(dsImaging:::.effective_radiomics_profile(c(base, list(voxel_batch = 33))), "invalid")
  x <- dsImaging:::.effective_radiomics_profile(c(base, list(voxel_batch = 32,
    parameters = list(setting = list(binCount = 8, normalizeScale = 10,
      resampledPixelSpacing = c(0, 1, 2)), featureClass = list(glcm = "Contrast"),
      imageType = list(LoG = list(sigma = c(1, 2)))))))
  expect_null(x$document$pyradiomics$setting$binWidth)
  expect_equal(unlist(x$document$pyradiomics$setting$resampledPixelSpacing), c(0, 1, 2))
  expect_named(x$document$pyradiomics$featureClass, "glcm")
  expect_named(x$document$pyradiomics$imageType, "LoG")
  expect_named(dsImaging:::.radiomics_snapshot_config(x)$voxel_limits,
    c("kernel_radius", "voxel_batch", "input_voxels", "output_bytes", "memory_mb", "timeout_secs"))
  explicit <- dsImaging:::.effective_radiomics_profile(c(base,
    list(bin_width = 70, voxel_batch = 32, parameters = list(setting = list(binCount = 8)))))
  expect_equal(explicit$document$pyradiomics$setting$binWidth, 70)
  expect_null(explicit$document$pyradiomics$setting$binCount)
})

test_that("voxel aggregate gates count patients and give scans equal within-patient weight", {
  withr::local_options(list(dsimaging.nfilter.subset = 3L, dsimaging.nfilter.tab = 3L))
  values <- c(rep(10, 100), 20, 30, 40)
  patients <- c(rep("a", 100), "b", "c", "d")
  entry <- list(features = "original_firstorder_Mean", statistics = "mean",
    roster = list(privacy_ids = patients), settings_hash = strrep("a", 64),
    policy = list(min_patients = 3L, min_distinct = 3L, max_fraction = .5),
    data = data.frame(patient = patients, feature = "original_firstorder_Mean",
      statistic = "mean", value = values))
  result <- dsImaging:::.imaging_map_summary_compute(entry)
  expect_equal(result$estimates$patient_mean, 25)
  expect_named(result, c("status", "definition", "effective_settings_fingerprint", "estimates"))
  expect_named(result$estimates, c("feature", "roi_statistic", "patient_mean"))
  small <- entry; small$roster$privacy_ids <- rep(c("a", "b"), 52)
  small$data$patient <- rep(c("a", "b"), length.out = nrow(small$data))
  missing <- entry; missing$data$value[1] <- NA_real_
  dominant <- entry; dominant$data$value[103] <- 10000
  constant <- entry; constant$data$value[] <- 2
  for (bad in list(small, missing, dominant, constant))
    expect_identical(dsImaging:::.imaging_map_summary_compute(bad), list(status = "suppressed"))
  withr::local_options(list(dsimaging.nfilter.subset = 5L))
  expect_identical(dsImaging:::.imaging_map_summary_compute(entry), list(status = "suppressed"))
  withr::local_options(list(dsimaging.nfilter.subset = 3L, nfilter.subset = 5L))
  expect_identical(dsImaging:::.imaging_map_summary_compute(entry), list(status = "suppressed"))
})

test_that("frozen ROI protocols reject aliases, overlap, mutation and lost authorization", {
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")))
  root <- withr::local_tempdir()
  metadata <- file.path(root, "samples.csv")
  utils::write.csv(data.frame(sample_id = paste0("scan", 1:4), patient_id = paste0("patient", 1:4)), metadata, row.names = FALSE)
  env <- new.env(parent = globalenv())
  assign_test_imaging_handle(metadata, env = env)
  document <- list(effective_settings_hash = strrep("c", 64), samples = lapply(1:4, function(i)
    list(sample_id = paste0("scan", i), maps = list(original_firstorder_Mean = list(roi = list(mean = 10*i))))))
  source <- list(identity = "private", hash = "private-hash", doc = document)
  testthat::local_mocked_bindings(.imaging_map_summary_source = function(...) source, .package = "dsImaging")
  imaging_map_summary_register("roi", "img", "asset", "original_firstorder_Mean",
    statistics = "mean", owner_env = env, min_patients = 3)
  expect_silent(imaging_map_summary_register("roi", "img", "asset", "original_firstorder_Mean",
    statistics = "mean", owner_env = env, min_patients = 3))
  expect_error(imaging_map_summary_register("alias", "img", "asset", "original_firstorder_Mean",
    statistics = "mean", owner_env = env, min_patients = 3), "ledger")
  env2 <- new.env(parent = globalenv())
  assign_test_imaging_handle(metadata, dataset_id = "overlap", env = env2)
  expect_error(imaging_map_summary_register("overlap", "img", "asset", "original_firstorder_Mean",
    statistics = "mean", owner_env = env2, min_patients = 3), "overlapping")
  value <- eval(quote(imagingMapSummaryDS("img", "roi")), env)
  expect_identical(value$status, "ok")
  expect_equal(value$estimates$patient_mean, 25)
  source$hash <- "tampered"
  expect_error(eval(quote(imagingMapSummaryDS("img", "roi")), env), "unavailable or unauthorized")
  source$hash <- "private-hash"
  rm("img", envir = env)
  expect_error(eval(quote(imagingMapSummaryDS("img", "roi")), env), "unavailable or unauthorized")
})

test_that("map source assets are excluded from all patient-table assignment routes", {
  expect_equal(dsImaging:::.asset_kind("voxel_map_root"), "voxel_map_root")
  desc <- read.dcf(system.file("DESCRIPTION", package = "dsImaging"))
  expect_match(desc[, "AggregateMethods"], "imagingMapSummaryDS")
  expect_false(grepl("imaging_map_summary_register|imagingResolveReference", desc[, "AggregateMethods"]))
  expect_false(grepl("imaging_map_summary_register|imagingResolveReference", desc[, "AssignMethods"]))
})

test_that("voxel maps match direct PyRadiomics with sensitive settings and source geometry", {
  python <- Sys.getenv("DSIMAGING_TEST_PYTHON", "")
  skip_if(!nzchar(python), "Set DSIMAGING_TEST_PYTHON for the voxel numerical test")
  root <- withr::local_tempdir()
  base <- list(name = "voxel_map_firstorder_v1",
    parameters = list(featureClass = list(firstorder = c("Mean", "Entropy"))))
  variants <- list(base = list(), radius = list(kernel_radius = 1),
    unmasked = list(masked_kernel = FALSE), batch = list(voxel_batch = 7),
    nan = list(init_value = "nan"), width = list(bin_width = 70), count = list(bin_count = 5),
    normalize = list(normalize = TRUE, parameters = list(setting = list(normalizeScale = 100))),
    resample = list(parameters = list(setting = list(resampledPixelSpacing = c(1,1,1), interpolator = "sitkLinear"))),
    filters = list(parameters = list(imageType = list(Original = list(), LoG = list(sigma = 1), Wavelet = list(wavelet = "haar")))),
    arithmetic = list(parameters = list(imageType = stats::setNames(rep(list(list()), 6),
      c("Original", "Square", "SquareRoot", "Logarithm", "Exponential", "Gradient")))),
    resegment = list(parameters = list(setting = list(resegmentRange = c(-50, 100)))),
    filter_label = list(parameters = list(imageType = list(Original = list(label = 2), Square = list()))),
    textures = list(parameters = list(featureClass = list(glcm = "Contrast", glrlm = "RunEntropy",
      glszm = "ZoneEntropy", gldm = "DependenceEntropy", ngtdm = "Coarseness"),
      setting = list(force2D = TRUE, force2Ddimension = 0, distances = 1))), public = list())
  cases <- lapply(names(variants), function(name) {
    profile <- utils::modifyList(base, variants[[name]])
    if (name == "textures") profile$parameters$featureClass$firstorder <- NULL
    effective <- dsImaging:::.effective_radiomics_profile(profile)
    path <- file.path(root, paste0(name, ".json"))
    writeBin(charToRaw(effective$json), path)
    list(name = name, path = path)
  })
  path <- file.path(root, "cases.json")
  jsonlite::write_json(cases, path, auto_unbox = TRUE)
  public <- Sys.getenv("DSIMAGING_TEST_VOXEL_PUBLIC", "")
  result <- processx::run(python, c("-B", test_path("fixtures", "voxel_parity.py"),
    "--python-dir", system.file("python", package = "dsImaging"), "--cases", path,
    if (nzchar(public)) c("--public-dir", public)),
    timeout = 500000, error_on_status = FALSE,
    env = c(PYTHONDONTWRITEBYTECODE = "1", ITK_GLOBAL_DEFAULT_NUMBER_OF_THREADS = "2", OPENBLAS_NUM_THREADS = "2"))
  expect_equal(result$status, 0L, info = result$stderr)
  if (result$status == 0L) expect_true(jsonlite::fromJSON(tail(strsplit(result$stdout, "\n")[[1]], 1))$pass)
})
