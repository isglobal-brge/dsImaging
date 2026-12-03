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

test_that("voxel measurements load as private assignable rows without registration", {
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")))
  root <- withr::local_tempdir()
  metadata <- file.path(root, "samples.csv")
  utils::write.csv(data.frame(sample_id = paste0("scan", 1:4), patient_id = c("a", "a", "b", "c"), label=c("case","case","control","case")), metadata, row.names = FALSE)
  env <- new.env(parent = globalenv())
  assign_test_imaging_handle(metadata, env = env, label_col="label")
  doc <- list(samples = lapply(1:4, function(i) list(sample_id = paste0("scan", i),
    maps = list(original_firstorder_Mean = list(roi = list(mean = 10*i, q25 = i, q50 = 2*i, q75 = 3*i))))))
  testthat::local_mocked_bindings(.imaging_voxel_manifest = function(...) doc, .package = "dsImaging")
  authorized <- dsImaging:::.authorized_imaging_dataset("img", owner_env = env)
  rows <- dsImaging:::.imaging_map_measurements(authorized, list(path_or_root = root))
  patients <- dsImaging:::.imaging_patient_frame(rows, authorized, "mean")
  expect_identical(class(patients), "data.frame")
  expect_equal(patients$patient_id, c("a", "b", "c"))
  expect_equal(patients$original_firstorder_Mean_mean, c(15, 30, 40))
  expect_equal(patients$original_firstorder_Mean_q50, c(3, 6, 8))
  expect_false(any(c("path", "maps", "image") %in% names(patients)))
  db <- dsImaging:::.asset_db_connect()
  on.exit(dsImaging:::.asset_db_close(db), add=TRUE)
  asset <- dsImaging:::.asset_register(db, "lung", "voxel_map_root", root,
    visibility="global", collection_seal=strrep("a",64))
  assigned <- eval(substitute(imagingLoadAssetDS("img", ASSET, include_metadata=TRUE),
    list(ASSET=asset)), envir=env)
  expect_named(assigned, c("patient_id", "sample_id", "original_firstorder_Mean_mean",
    "original_firstorder_Mean_q25", "original_firstorder_Mean_q50", "original_firstorder_Mean_q75", "label"))
  expect_equal(assigned$label, c("case","control","case"))
  expect_equal(assigned$original_firstorder_Mean_mean,c(10,30,40))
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
