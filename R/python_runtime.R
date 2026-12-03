# Optional utility interpreter. Never provisions at load or first use.
# Resource admission and fingerprints are implemented in R.
.python3 <- function() {
  python <- getOption("dsimaging.python", Sys.getenv("DSIMAGING_PYTHON", ""))
  if (!is.character(python) || length(python) != 1L || is.na(python) ||
      !nzchar(python) || !file.exists(python) || file.access(python, 1L) != 0L) {
    stop("runtime_missing: an administrator must configure an existing Python runtime.",
         call. = FALSE)
  }
  python
}
