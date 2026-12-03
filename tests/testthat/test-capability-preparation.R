capability_test_receipt <- function(id, python) {
  config <- dsImaging:::.imaging_capability_manifest(id)
  info <- file.info(python)
  list(schema_version = 1L, capability = id, variant = config$variant$id,
    manifest_sha256 = config$sha256, installed = TRUE, validated = TRUE,
    enabled = TRUE, requires_model = FALSE, python = python,
    identity = list(python_sha256 = digest::digest(python, file = TRUE, algo = "sha256")),
    files = list(list(path = python, size = info$size, mtime = as.numeric(info$mtime))),
    markers = list(), runners = config$variant$runners,
    runtime_fingerprint = paste(rep("b", 64), collapse = ""))
}

test_that("unprepared capabilities are never advertised as executable", {
  root <- withr::local_tempdir()
  withr::local_options(dsimaging.analysis.home = root, dshpc.home = root)
  testthat::local_mocked_bindings(.imaging_run_admin = function(...) stop("must not execute"),
    .package = "dsImaging")
  rows <- dsImaging::doctor()
  expect_identical(rows$id, c("radiomics-cpu", "segmentation-cpu", "segmentation-gpu", "foundation-model"))
  expect_false(any(rows$configured | rows$installed | rows$validated | rows$enabled | rows$ready))
  expect_identical(rows$reason_code, c(rep("not_prepared", 3), "reserved"))
  expect_error(dsImaging:::.imaging_require_capability("radiomics-cpu"), "not_prepared")
  expect_error(dsImaging::prepare("foundation-model"), "reserved")
  public <- imagingCapabilitiesDS()
  expect_identical(public$capabilities, rows)
  expect_false(any(public$runners$ready))
  expect_false(grepl(root, jsonlite::toJSON(public), fixed = TRUE))
})

test_that("receipt identity is scoped and checks installed runtime changes", {
  root <- withr::local_tempdir()
  withr::local_options(dsimaging.analysis.home = root)
  python <- file.path(root, "python")
  writeLines("fixture runtime", python)
  receipt <- capability_test_receipt("radiomics-cpu", python)
  dsImaging:::.imaging_capability_write("radiomics-cpu", receipt)
  identity <- dsImaging:::.imaging_capability_identity("radiomics-cpu")
  expect_true(dsImaging::doctor("radiomics-cpu")$ready)
  other <- capability_test_receipt("segmentation-cpu", python)
  dsImaging:::.imaging_capability_write("segmentation-cpu", other)
  expect_identical(dsImaging:::.imaging_capability_identity("radiomics-cpu"), identity)
  expect_error(dsImaging:::.imaging_require_capability("radiomics-cpu", "wsi_tile"), "unavailable")
  receipt$enabled <- FALSE
  dsImaging:::.imaging_capability_write("radiomics-cpu", receipt)
  disabled <- dsImaging::doctor("radiomics-cpu")
  expect_true(disabled$installed && disabled$validated)
  expect_identical(disabled$reason_code, "disabled")
  receipt$enabled <- TRUE
  dsImaging:::.imaging_capability_write("radiomics-cpu", receipt)
  writeLines("changed runtime", python)
  expect_false(dsImaging::doctor("radiomics-cpu")$validated)
  expect_error(dsImaging:::.imaging_require_capability("radiomics-cpu"), "validation_required")
})

test_that("legacy ready markers and YAML existence do not enable capabilities", {
  root <- withr::local_tempdir()
  dir.create(file.path(root, "runners"))
  writeLines("name: pyradiomics_extract", file.path(root, "runners", "pyradiomics_extract.yml"))
  dir.create(file.path(root, "radiomics"))
  writeLines("ready", file.path(root, "radiomics", ".dsimaging_ready"))
  withr::local_options(dsimaging.analysis.home = root, dshpc.home = root,
    dsimaging.analysis.venv_root = root)
  health <- dsImaging:::.imaging_runner_health()
  expect_true(health$present[health$runner == "pyradiomics_extract"])
  expect_false(any(health$ready))
})

test_that("locked inventories have exact complete artifact hashes and explicit Torch variants", {
  for (id in c("radiomics-cpu", "segmentation-cpu", "segmentation-gpu")) {
    manifest <- dsImaging:::.imaging_capability_manifest(id)
    for (variant in manifest$manifest$variants) {
      inventory <- jsonlite::fromJSON(file.path(manifest$directory, variant$inventory), simplifyVector = FALSE)
      lock <- paste(readLines(file.path(manifest$directory, variant$lock)), collapse = "\n")
      for (package in inventory$packages) {
        expect_match(lock, paste0(package$name, "==", package$version), fixed = TRUE)
        expect_true(length(package$artifacts) > 0L)
        for (artifact in package$artifacts) {
          expect_match(artifact$sha256, "^[0-9a-f]{64}$")
          expect_match(lock, paste0("--hash=sha256:", artifact$sha256), fixed = TRUE)
        }
      }
      if (!is.null(variant$torch_variant)) {
        torch <- Filter(function(x) x$name == "torch", inventory$packages)[[1L]]
        expect_identical(torch$version,
          if (variant$torch_variant == "cpu") "2.5.1+cpu" else "2.5.1")
      }
    }
  }
})

test_that("prepare never downloads Python or implicitly chooses package versions", {
  expect_error(dsImaging::prepare("radiomics-cpu", container = "example:latest"), "immutable sha256")
  python <- withr::local_tempfile()
  writeLines("placeholder", python)
  expect_error(dsImaging::prepare("radiomics-cpu", python = python, install = TRUE), "prefetched wheelhouse")
  expect_error(dsImaging::prepare("segmentation-cpu", variant = "unknown"), "Unknown capability variant")
})
