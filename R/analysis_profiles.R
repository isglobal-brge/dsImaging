# Module: Radiomics Profile Registry
# Manages PyRadiomics extraction profiles (YAML settings files).

# Fixed public metadata is separate from the immutable historical YAML.
# The 2014 supplement (ncomms5006-s1.pdf, Figure 1 and feature 16) specifies
# Compactness2. The replication documents its sphericity-cubed equivalence:
# https://pmc.ncbi.nlm.nih.gov/articles/PMC6805885/ (Data processing).
.aerts_profile_metadata <- function(profile_name) {
  switch(profile_name,
    aerts_signature_v1 = list(
      description = paste("Aerts-inspired historical four-feature client selection:",
        "Energy, Compactness1, original and wavelet-HLH GLRLM",
        "RunLengthNonUniformity. The unchanged YAML also enables other",
        "wavelet candidates when no selected_features filter is supplied."),
      selected_features = c("original_firstorder_Energy",
        "original_shape_Compactness1", "original_glrlm_RunLengthNonUniformity",
        "wavelet-HLH_glrlm_RunLengthNonUniformity")),
    aerts_signature_v2 = list(
      description = paste("Published Aerts four-feature selection: Energy,",
        "Compactness2 (sphericity cubed), original and wavelet-HLH GLRLM",
        "GrayLevelNonUniformity; historical PyRadiomics settings retained."),
      selected_features = c("original_firstorder_Energy",
        "original_shape_Compactness2", "original_glrlm_GrayLevelNonUniformity",
        "wavelet-HLH_glrlm_GrayLevelNonUniformity")),
    NULL)
}

#' List available radiomics profiles bundled with dsImaging
#' @export
list_imaging_radiomics_profiles <- function() {
  # Bundled profiles
  bundled_dir <- system.file("profiles", package = "dsImaging")
  profiles <- character(0)
  if (nzchar(bundled_dir) && dir.exists(bundled_dir)) {
    profiles <- sub("\\.yaml$", "", list.files(bundled_dir, "\\.yaml$"))
  }

  # Admin-installed profiles
  admin_dir <- file.path(.imaging_analysis_option("home", "/var/lib/dsimaging"), "profiles")
  if (dir.exists(admin_dir)) {
    profiles <- c(profiles, sub("\\.yaml$", "", list.files(admin_dir, "\\.yaml$")))
  }

  unique(profiles)
}

#' Get a radiomics profile path
#' @keywords internal
.get_profile_path <- function(profile_name) {
  if (!is.character(profile_name) || length(profile_name) != 1L ||
      is.na(profile_name) || !grepl("^[a-zA-Z0-9_]+$", profile_name)) return(NULL)

  # Admin override
  admin_path <- file.path(.imaging_analysis_option("home", "/var/lib/dsimaging"),
    "profiles", paste0(profile_name, ".yaml"))
  if (file.exists(admin_path)) return(admin_path)

  # Bundled
  bundled_path <- system.file("profiles", paste0(profile_name, ".yaml"),
    package = "dsImaging")
  if (nzchar(bundled_path) && file.exists(bundled_path)) return(bundled_path)

  NULL
}

#' Read a radiomics profile as a list
#'
#' @param profile_name Profile name without the `.yaml` suffix.
#' @return Parsed profile as a list.
#' @export
read_imaging_radiomics_profile <- function(profile_name) {
  path <- .get_profile_path(profile_name)
  if (is.null(path)) stop("Profile not found: ", profile_name, call. = FALSE)
  if (requireNamespace("yaml", quietly = TRUE)) {
    yaml::read_yaml(path)
  } else {
    jsonlite::fromJSON(readLines(path, warn = FALSE), simplifyVector = FALSE)
  }
}

#' List available radiomics profiles
#' @export
list_radiomics_profiles <- function() {
  list_imaging_radiomics_profiles()
}

#' Read a radiomics profile as a list
#'
#' @param profile_name Profile name without the `.yaml` suffix.
#' @return Parsed profile as a list.
#' @export
read_radiomics_profile <- function(profile_name) {
  read_imaging_radiomics_profile(profile_name)
}

# Canonical JSON uses sorted mapping keys and preserves sequence order, including
# repeated voxel spacing values. Empty PyRadiomics option maps must remain {}.
.radiomics_json_value <- function(value) {
  if (is.null(value)) return("null")
  if (is.list(value)) {
    if (!is.null(names(value)) || length(value) == 0L) {
      keys <- sort(names(value) %||% character(), method = "radix")
      entries <- vapply(keys, function(key) paste0(
        jsonlite::toJSON(key, auto_unbox = TRUE), ":",
        .radiomics_json_value(value[[key]])), character(1))
      return(paste0("{", paste(entries, collapse = ","), "}"))
    }
    return(paste0("[", paste(vapply(value, .radiomics_json_value,
      character(1)), collapse = ","), "]"))
  }
  as.character(jsonlite::toJSON(value, auto_unbox = TRUE, digits = NA,
    null = "null", na = "null"))
}

.radiomics_profile_document <- function(profile) {
  path <- .get_profile_path(profile$name)
  if (is.null(path)) stop("Unknown radiomics profile.", call. = FALSE)
  if (file.info(path)$size > 1024^2) {
    stop("Radiomics profile exceeds the configuration size limit.", call. = FALSE)
  }
  document <- yaml::read_yaml(path, eval.expr = FALSE)
  if (!is.list(document) || is.null(names(document)) ||
      anyDuplicated(names(document)) ||
      any(!names(document) %in% c("setting", "voxelSetting", "imageType", "featureClass"))) {
    stop("Unsupported radiomics profile document.",
      call. = FALSE)
  }
  for (field in c("setting", "imageType", "featureClass")) {
    value <- document[[field]] %||% list()
    if (!is.list(value) || (length(value) && is.null(names(value))) ||
        anyDuplicated(names(value))) {
      stop("Radiomics profile sections must be mappings.", call. = FALSE)
    }
    document[[field]] <- value
  }
  overrides <- profile$parameters %||% list()
  for (section in names(overrides)) {
    if (section %in% c("imageType", "featureClass")) {
      document[section] <- overrides[section]
    } else for (key in names(overrides[[section]])) {
      document[[section]][key] <- overrides[[section]][key]
    }
  }
  if (any(c("voxelBased", "kernelRadius") %in% names(document$setting))) {
    stop("Use voxel_based and voxelSetting, not voxel keys in setting.", call. = FALSE)
  }
  voxel <- profile$voxel_based %||% !is.null(document$voxelSetting)
  if (voxel) {
    document$voxelSetting <- utils::modifyList(list(kernelRadius = 2L,
      maskedKernel = TRUE, initValue = 0, voxelBatch = 256L),
      document$voxelSetting %||% list(), keep.null = TRUE)
    aliases <- c(kernel_radius = "kernelRadius", masked_kernel = "maskedKernel",
      init_value = "initValue", voxel_batch = "voxelBatch")
    for (field in names(aliases)) if (!is.null(profile[[field]]))
      document$voxelSetting[[aliases[[field]]]] <- profile[[field]]
    if (is.nan(document$voxelSetting$initValue)) document$voxelSetting$initValue <- "nan"
    .imaging_validate_voxel_options(document$voxelSetting)
  } else {
    if (any(c("kernel_radius", "masked_kernel", "init_value", "voxel_batch") %in% names(profile)))
      stop("Voxel controls require voxel_based = TRUE.", call. = FALSE)
    document$voxelSetting <- NULL
  }
  setting_names <- c("bin_width" = "binWidth", "force2D" = "force2D",
    "normalize" = "normalize")
  if ("binWidth" %in% names(overrides$setting) && !"binCount" %in% names(overrides$setting))
    document$setting$binCount <- NULL
  if ("binCount" %in% names(overrides$setting) && !"binWidth" %in% names(overrides$setting))
    document$setting$binWidth <- NULL
  for (field in names(setting_names)) {
    if (!is.null(profile[[field]])) {
      document$setting[[setting_names[[field]]]] <- profile[[field]]
    }
  }
  if (!is.null(profile$bin_width)) document$setting$binCount <- NULL
  if (!is.null(profile$bin_count)) {
    document$setting$binCount <- profile$bin_count
    document$setting$binWidth <- NULL
  }
  if (!is.null(profile$resampled_spacing)) {
    document$setting$resampledPixelSpacing <- as.list(as.numeric(strsplit(
      profile$resampled_spacing, ",", fixed = TRUE)[[1L]]))
  }
  if (!is.null(profile$feature_classes)) {
    keys <- strsplit(profile$feature_classes, ",", fixed = TRUE)[[1L]]
    # Selecting a class enables all its features, as the public selector states.
    document$featureClass <- stats::setNames(rep(list(NULL), length(keys)), keys)
  }
  if (!is.null(profile$image_types)) {
    keys <- strsplit(profile$image_types, ",", fixed = TRUE)[[1L]]
    # Preserve filter-specific parameters from the named base profile.
    document$imageType <- stats::setNames(lapply(keys, function(key)
      document$imageType[[key]] %||% list()), keys)
  }
  if (length(document$featureClass) == 0L || length(document$imageType) == 0L) {
    stop("Radiomics profiles must explicitly select features and image types.",
      call. = FALSE)
  }
  for (key in names(document$featureClass)) {
    value <- document$featureClass[[key]]
    if (!is.null(value)) {
      if (!is.character(value) && !is.list(value)) {
        stop("Radiomics feature selections must be sequences.", call. = FALSE)
      }
      document$featureClass[key] <- list(if (length(value))
        as.list(unname(unlist(value, use.names = FALSE))) else NULL)
    }
  }
  # These parameter schema fields are sequences even when they have one value.
  sequences <- c("resampledPixelSpacing", "distances", "resegmentRange", "sigma")
  normalize_settings <- function(settings) {
    # R's YAML parser reads forms such as 1e-6 as text, while PyRadiomics' YAML
    # parser reads them as numbers. Normalize using the parameter schema types.
    integers <- c("minimumROIDimensions", "minimumROISize", "label",
      "label_channel", "binCount", "padDistance", "force2Ddimension",
      "start_level", "level", "lbp2DSamples", "lbp3DLevels",
      "lbp3DIcosphereSubdivision", "voxelArrayShift", "gldm_a")
    numbers <- c("geometryTolerance", "binWidth", "normalizeScale", "removeOutliers",
      "lbp2DRadius", "lbp3DIcosphereRadius", integers)
    for (field in intersect(names(settings), numbers)) {
      if (!is.null(settings[[field]])) settings[[field]] <- .imaging_scalar_number(
        settings[[field]], field, integer = field %in% integers)
    }
    for (field in intersect(names(settings), sequences)) {
      if (!is.null(settings[[field]])) {
        values <- suppressWarnings(as.numeric(unlist(settings[[field]])))
        if (anyNA(values) || any(!is.finite(values))) {
          stop("Radiomics numeric sequence is invalid.", call. = FALSE)
        }
        if (identical(field, "distances")) {
          if (any(values != round(values))) stop("Radiomics distances must be integers.",
            call. = FALSE)
          values <- as.integer(values)
        }
        settings[[field]] <- as.list(unname(values))
      }
    }
    settings
  }
  document$setting <- normalize_settings(document$setting)
  for (key in names(document$imageType)) {
    options <- document$imageType[[key]] %||% list()
    if (!is.list(options) || (length(options) && is.null(names(options)))) {
      stop("Radiomics image type options must be mappings.", call. = FALSE)
    }
    # An analyst override is authoritative across every enabled filter; a
    # filter-local value in the base YAML cannot silently shadow that request.
    for (field in names(setting_names)) {
      if (!is.null(profile[[field]])) options[[setting_names[[field]]]] <- NULL
    }
    if (!is.null(profile$bin_width)) options$binCount <- NULL
    if (!is.null(profile$bin_count)) { options$binCount <- NULL; options$binWidth <- NULL }
    # Explicit general overrides win over inherited filter-local values. An
    # explicit imageType mapping is itself authoritative and is kept intact.
    if (is.null(overrides$imageType)) for (field in names(overrides$setting))
      options[[field]] <- NULL
    if (is.null(overrides$imageType) && any(c("binWidth", "binCount") %in% names(overrides$setting))) {
      options$binWidth <- NULL; options$binCount <- NULL
    }
    if (!is.null(profile$resampled_spacing)) options$resampledPixelSpacing <- NULL
    document$imageType[[key]] <- normalize_settings(options)
  }
  if (voxel && any(c("shape", "shape2D") %in% names(document$featureClass)))
    stop("PyRadiomics shape classes are region descriptors and have no voxel implementation.", call. = FALSE)
  if ("LoG" %in% names(document$imageType) &&
      is.null(document$imageType$LoG$sigma) && is.null(document$setting$sigma)) {
    stop("LoG requires sigma values in the administrator profile.", call. = FALSE)
  }
  document
}

# Build once in R; at submission snapshot these exact canonical bytes. The
# public digest binds scientific settings and the output feature selection, but
# no site data, storage routes, model credentials or patient identifiers.
.effective_radiomics_profile <- function(profile, snapshot = FALSE) {
  profile <- .imaging_profile_spec(profile)
  parameters <- tryCatch(suppressWarnings(.radiomics_profile_document(profile)),
    error = function(e) stop("Radiomics profile is unavailable or invalid.", call. = FALSE))
  document <- list(schema_version = 1L,
    pyradiomics = parameters,
    selected_features = as.character(profile$selected_features %||% character()))
  json <- paste0('{"schema_version":1,"pyradiomics":',
    .radiomics_json_value(document$pyradiomics), ',"selected_features":',
    jsonlite::toJSON(document$selected_features, auto_unbox = FALSE), "}")
  if (!is.null(parameters$voxelSetting)) {
    document$schema_version <- 2L
    document$voxel_based <- TRUE
    document$map_geometry <- "source_nearest"
    json <- paste0('{"schema_version":2,"voxel_based":true,"map_geometry":"source_nearest","pyradiomics":',
      .radiomics_json_value(parameters), ',"selected_features":',
      jsonlite::toJSON(document$selected_features, auto_unbox = FALSE), "}")
  }
  hash <- digest::digest(charToRaw(json), algo = "sha256", serialize = FALSE)
  path <- if (isTRUE(snapshot)) tryCatch(
    suppressWarnings(.snapshot_effective_radiomics(json, hash)),
    error = function(e) stop("Effective radiomics profile could not be validated or persisted.",
      call. = FALSE)) else NULL
  list(document = document, json = json, effective_settings_hash = hash,
    settings_file = path)
}

.radiomics_snapshot_config <- function(effective) {
  out <- list(settings_file = effective$settings_file,
    settings_sha256 = effective$effective_settings_hash)
  if (isTRUE(effective$document$voxel_based)) out$voxel_limits <- .imaging_voxel_limits()
  out
}

.validate_radiomics_settings_file <- function(path) {
  if (!requireNamespace("processx", quietly = TRUE)) {
    stop("Radiomics schema validation requires the prepared radiomics-cpu capability.",
      call. = FALSE)
  }
  receipt <- .imaging_capability_receipt("radiomics-cpu")
  container <- receipt$container
  code <- paste("import json, sys", "from radiomics import featureextractor",
    "document = json.load(sys.stdin)",
    "v = document['pyradiomics'].get('voxelSetting', {})",
    "if v.get('initValue') == 'nan': v['initValue'] = float('nan')",
    "import importlib",
    "types = document['pyradiomics'].get('imageType', {})",
    "if 'LBP2D' in types: importlib.import_module('skimage')",
    "if 'LBP3D' in types: [importlib.import_module(x) for x in ('scipy', 'trimesh')]",
    "featureextractor.RadiomicsFeatureExtractor(document['pyradiomics'])", sep = "\n")
  if (!is.null(container)) {
    runtime <- receipt$container_runtime
    if (!is.character(container) || length(container) != 1L || is.na(container) ||
        !grepl("@sha256:[0-9a-f]{64}$", container) ||
        !is.character(runtime) || length(runtime) != 1L || is.na(runtime) ||
        !runtime %in% c("docker", "podman")) {
      stop("Radiomics schema validation requires a prepared immutable container.",
        call. = FALSE)
    }
    # Only scientific configuration is streamed on stdin. No host paths,
    # patient data or credentials are mounted into this validation container.
    command <- runtime
    args <- c("run", "--rm", "--pull=never", "--network=none", "--read-only",
      "--interactive", "--entrypoint", "python", container, "-B", "-c", code)
  } else {
    python <- .imaging_capability_python("radiomics-cpu")
    if (!is.character(python) || length(python) != 1L || !file.exists(python)) {
      stop("Radiomics schema validation requires the prepared radiomics-cpu capability.",
        call. = FALSE)
    }
    command <- python
    args <- c("-B", "-c", code)
  }
  result <- tryCatch(processx::run(command, args, stdin = path,
    error_on_status = FALSE, timeout = 30000,
    env = c(PYTHONDONTWRITEBYTECODE = "1")), error = function(e) NULL)
  if (is.null(result) || result$status != 0L) {
    stop("Effective radiomics profile failed PyRadiomics schema validation.",
      call. = FALSE)
  }
  invisible(TRUE)
}

.snapshot_effective_radiomics <- function(json, hash) {
  root <- file.path(.imaging_analysis_home(), "runtime", "effective-profiles")
  if (.imaging_runner_path_is_symlink(root)) {
    stop("Radiomics snapshot directory must not be a symbolic link.", call. = FALSE)
  }
  dir.create(root, recursive = TRUE, showWarnings = FALSE, mode = "0770")
  path <- file.path(root, paste0(hash, ".json"))
  if (file.exists(path)) {
    .verify_radiomics_snapshot(list(settings_file = path, settings_sha256 = hash))
    .validate_radiomics_settings_file(path)
    return(path)
  }
  temporary <- tempfile(".profile-", tmpdir = root)
  on.exit(unlink(temporary), add = TRUE)
  writeBin(charToRaw(json), temporary)
  .validate_radiomics_settings_file(temporary)
  if (!Sys.chmod(temporary, "0440", use_umask = FALSE) ||
      !file.rename(temporary, path)) {
    stop("Cannot persist the effective radiomics profile.", call. = FALSE)
  }
  .verify_radiomics_snapshot(list(settings_file = path, settings_sha256 = hash))
  path
}

.verify_radiomics_snapshot <- function(snapshot) {
  path <- snapshot$settings_file
  hash <- snapshot$settings_sha256
  if (!is.character(path) || length(path) != 1L || is.na(path) ||
      !is.character(hash) || length(hash) != 1L || is.na(hash) ||
      !grepl("^[0-9a-f]{64}$", hash) ||
      .imaging_runner_path_is_symlink(path) || !file.exists(path) ||
      !identical(digest::digest(file = path, algo = "sha256"), hash)) {
    stop("Generation processing profile no longer matches its snapshot.",
      call. = FALSE)
  }
  invisible(hash)
}
