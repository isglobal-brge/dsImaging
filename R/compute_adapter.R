# Optional compute is loaded lazily; scientific jobs use the public 0.5.0 SDK.
.imaging_compute_home <- function() {
  # Read storage configuration without loading optional compute.
  environment_home <- Sys.getenv("DSHPC_HOME", "")
  home <- getOption("dshpc.home", getOption("default.dshpc.home",
    if (nzchar(environment_home)) environment_home else "/srv/dshpc"))
  if (!is.character(home) || length(home) != 1L || is.na(home) || !nzchar(home))
    stop("Compute storage is not configured.", call. = FALSE)
  home
}

.ensure_imaging_compute <- function() {
  home <- .imaging_compute_home()
  if (identical(.dsimaging_env$compute_home, home)) return(invisible(TRUE))
  .register_imaging_analysis_runners()
  .register_imaging_publishers()
  .dsimaging_env$compute_home <- home
  invisible(TRUE)
}

.register_imaging_publishers <- function() {
  for (kind in c("imaging_asset", "imaging_radiomics_asset", "imaging_radiomics_image_result"))
    dsHPC::register_dshpc_publisher(kind, .imaging_v2_commit, interface = "v2",
      validator = .imaging_v2_validate)
  if (exists(".register_foundation_model_publishers", mode = "function"))
    .register_foundation_model_publishers()
  invisible(TRUE)
}

.imaging_optional_package <- function(package, capability) {
  if (!requireNamespace(package, quietly = TRUE)) {
    stop(capability, "_unavailable: administrator must install ", package, ".",
         call. = FALSE)
  }
  invisible(TRUE)
}

.imaging_read_parquet <- function(...) {
  .imaging_optional_package("arrow", "parquet")
  arrow::read_parquet(...)
}

.imaging_write_parquet <- function(...) {
  .imaging_optional_package("arrow", "parquet")
  arrow::write_parquet(...)
}
