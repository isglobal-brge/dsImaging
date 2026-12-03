# Voxel maps use the same admitted roster, signed completion and private asset
# catalogue as images. No map payload or per-patient ROI measurement is a DS
# aggregate or assignable feature table.
.imaging_radiomics_parameters <- function(parameters) {
  parameters <- .imaging_allowed_list(parameters,
    c("setting", "voxelSetting", "imageType", "featureClass"), "parameters")
  check <- function(value, depth = 0L) {
    if (depth > 6L || is.object(value) || !is.null(dim(value))) stop("Invalid radiomics parameter.")
    if (is.list(value)) {
      if (anyDuplicated(names(value)) || anyNA(names(value))) stop("Invalid parameter mapping.")
      lapply(value, check, depth = depth + 1L)
    } else if (!is.null(value) && (!is.atomic(value) ||
        !typeof(value) %in% c("character", "logical", "integer", "double") ||
        anyNA(value) || (is.numeric(value) && any(!is.finite(value)))))
      stop("Parameters must contain finite JSON values; use 'nan' for initValue.")
    invisible(NULL)
  }
  check(parameters)
  for (section in parameters) if (!is.list(section) ||
      (length(section) && is.null(names(section)))) stop("Parameter sections must be mappings.")
  if (nchar(.radiomics_json_value(parameters), type = "bytes") > 1024^2)
    stop("Radiomics parameters exceed the configuration budget.")
  parameters
}

.imaging_voxel_limits <- function() {
  defaults <- list(kernel_radius = 10L, voxel_batch = 4096L,
    input_voxels = 512 * 1024^2, output_bytes = 8 * 1024^3,
    memory_mb = 6144L, timeout_secs = 3600L)
  limits <- .imaging_allowed_list(getOption("dsimaging.voxel.limits", list()),
    names(defaults), "administrator voxel limits")
  for (key in names(limits)) {
    value <- .imaging_scalar_number(limits[[key]], key, min = 1)
    if (value != floor(value)) stop("Voxel limits must be whole numbers.")
    defaults[[key]] <- value
  }
  defaults
}

.imaging_validate_voxel_options <- function(value) {
  .imaging_allowed_list(value, c("kernelRadius", "maskedKernel", "initValue", "voxelBatch"), "voxelSetting")
  limits <- .imaging_voxel_limits()
  .imaging_scalar_number(value$kernelRadius, "kernelRadius", 1, limits$kernel_radius, integer = TRUE)
  .imaging_scalar_number(value$voxelBatch, "voxelBatch", 1, limits$voxel_batch, integer = TRUE)
  .imaging_scalar_logical(value$maskedKernel, "maskedKernel")
  if (!identical(value$initValue, "nan")) .imaging_scalar_number(value$initValue, "initValue")
  invisible(TRUE)
}

.imaging_radiomics_kind <- function(effective, scalar = "feature_table") {
  if (isTRUE(effective$document$voxel_based)) "voxel_map_root" else scalar
}

.imaging_voxel_manifest <- function(root, settings_hash = NULL, sample_ids = NULL,
                                     verify_values = TRUE) {
  entries <- c(root, list.files(root, recursive = TRUE, full.names = TRUE,
    all.files = TRUE, no.. = TRUE, include.dirs = TRUE))
  links <- Sys.readlink(entries)
  if (any(!is.na(links) & nzchar(links))) stop("Voxel assets cannot contain symbolic links.")
  path <- file.path(root, "dsimaging_output_manifest.json")
  if (!file.exists(path) || file.info(path)$size > 16 * 1024^2)
    stop("Voxel map manifest is unavailable.", call. = FALSE)
  doc <- jsonlite::fromJSON(path, simplifyVector = FALSE)
  if (!identical(as.integer(doc$schema_version), 1L) ||
      !identical(doc$artifact_type, "voxel_map_root") ||
      !identical(doc$map_geometry, "source_nearest") ||
      !grepl("^[0-9a-f]{64}$", doc$effective_settings_hash %||% "") ||
      (!is.null(settings_hash) && !identical(doc$effective_settings_hash, settings_hash)) ||
      !length(doc$samples)) stop("Invalid voxel map contract.", call. = FALSE)
  ids <- vapply(doc$samples, `[[`, character(1), "sample_id")
  if (anyDuplicated(ids) || (!is.null(sample_ids) && !setequal(ids, sample_ids)))
    stop("Voxel maps do not cover the admitted roster.", call. = FALSE)
  schema <- names(doc$samples[[1L]]$maps)
  if (!length(schema) || any(!grepl("^[a-zA-Z0-9_-]+$", schema)))
    stop("Invalid voxel feature schema.", call. = FALSE)
  for (sample in doc$samples) {
    files <- unlist(sample$files, use.names = FALSE)
    records <- sample$file_integrity
    map_files <- vapply(sample$maps, `[[`, character(1), "file")
    supports <- vapply(sample$maps, `[[`, character(1), "support")
    if (!setequal(names(sample$maps), schema) || anyDuplicated(names(sample$maps)) ||
        !setequal(files, c(supports, map_files)) ||
        anyDuplicated(c(supports, map_files)) || !sample$support %in% supports ||
        !sample$primary %in% map_files ||
        !grepl("^[0-9a-f]{64}$", sample$source_sha256 %||% "") ||
        !grepl("^[0-9a-f]{64}$", sample$mask_sha256 %||% "") ||
        length(records) != length(files) ||
        !setequal(vapply(records, `[[`, character(1), "path"), files))
      stop("Invalid voxel map membership or lineage.", call. = FALSE)
    for (record in records) {
      relative <- .snapshot_safe_relative_path(record$path)
      file <- file.path(root, relative)
      if (!grepl("[.]nii[.]gz$", relative) || .imaging_runner_path_is_symlink(file) ||
          !file.exists(file) || !identical(as.numeric(file.info(file)$size), as.numeric(record$size)) ||
          !identical(digest::digest(file = file, algo = "sha256"), record$sha256))
        stop("Voxel map integrity verification failed.", call. = FALSE)
    }
  }
  actual <- list.files(root, recursive = TRUE, pattern = "[.]nii([.]gz)?$", all.files = TRUE)
  expected <- unlist(lapply(doc$samples, `[[`, "files"), use.names = FALSE)
  if (anyDuplicated(expected) || !setequal(actual, expected)) stop("Unmapped voxel files.")
  if (verify_values) {
    script <- system.file("python", "dsimaging_voxel.py", package = "dsImaging")
    receipt <- .imaging_capability_receipt("radiomics-cpu")
    command <- .imaging_capability_python("radiomics-cpu")
    args <- c("-B", script, root, as.character(.imaging_voxel_limits()$memory_mb))
    if (!is.null(receipt$container)) {
      if (!grepl("@sha256:[0-9a-f]{64}$", receipt$container) ||
          !receipt$container_runtime %in% c("docker", "podman")) stop("Invalid prepared container.")
      command <- receipt$container_runtime
      args <- c("run", "--rm", "--pull=never", "--network=none", "--read-only",
        "--memory", paste0(.imaging_voxel_limits()$memory_mb, "m"),
        "--volume", paste0(normalizePath(root), ":/maps:ro"),
        "--volume", paste0(dirname(script), ":/validator:ro"),
        "--entrypoint", "python", receipt$container, "-B", "/validator/dsimaging_voxel.py", "/maps",
        as.character(.imaging_voxel_limits()$memory_mb))
    }
    checked <- processx::run(command, args, error_on_status = FALSE,
      timeout = 300000, env = c(PYTHONDONTWRITEBYTECODE = "1", OPENBLAS_NUM_THREADS = "2"))
    if (checked$status != 0L) stop("Voxel map geometry or ROI validation failed.", call. = FALSE)
  }
  doc
}

.imaging_collect_voxel_maps <- function(completed, root, spec, roster) {
  .verify_radiomics_snapshot(spec$profile_snapshot)
  samples <- list()
  for (i in seq_len(nrow(completed))) {
    source <- dirname(completed$artifact_relpath[[i]])
    doc <- .imaging_voxel_manifest(source, spec$profile_signature,
      completed$sample_id[[i]], verify_values = TRUE)
    sample <- doc$samples[[1L]]
    prefix <- sprintf("case_%06d", i)
    dir.create(file.path(root, prefix), showWarnings = FALSE, mode = "0700")
    replace <- function(path) paste(prefix, basename(path), sep = "/")
    for (record in sample$file_integrity) {
      dest <- file.path(root, replace(record$path))
      if (!file.copy(file.path(source, record$path), dest, overwrite = TRUE))
        stop("Could not retain voxel map asset.", call. = FALSE)
      Sys.chmod(dest, "0600")
    }
    sample$files <- lapply(sample$files, replace)
    sample$primary <- replace(sample$primary)
    sample$support <- replace(sample$support)
    sample$file_integrity <- lapply(sample$file_integrity, function(record) {
      record$path <- replace(record$path); record
    })
    sample$maps <- lapply(sample$maps, function(record) {
      record$file <- replace(record$file); record$support <- replace(record$support); record
    })
    samples[[i]] <- sample
  }
  doc$samples <- samples
  path <- file.path(root, "dsimaging_output_manifest.json")
  jsonlite::write_json(doc, path, auto_unbox = TRUE, pretty = TRUE, null = "null", digits = NA)
  .imaging_voxel_manifest(root, spec$profile_signature, roster$sample_ids, verify_values = FALSE)
  path
}
