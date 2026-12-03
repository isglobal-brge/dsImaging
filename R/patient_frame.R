# Patient assignment is an ASSIGN operation. No row or key crosses DSI.
.imaging_patient_frame <- function(data, authorized, scans = "first") {
  scans <- match.arg(scans, c("first", "mean", "error"))
  sample <- authorized$privacy$id_col
  patient <- authorized$privacy$privacy_unit_col
  roster <- .validate_imaging_privacy_roster(authorized$privacy_roster)
  if (!is.data.frame(data) || !sample %in% names(data)) stop("Sample key is unavailable.", call. = FALSE)
  ids <- .canonical_imaging_privacy_ids(data[[sample]])
  mapped <- roster$privacy_ids[match(ids, roster$sample_ids)]
  if (anyNA(mapped)) stop("Patient mapping is unavailable.", call. = FALSE)
  if (anyDuplicated(ids)) {
    roi <- intersect(c("roi_label", "roi"), names(data))
    if (length(roi) != 1L || anyDuplicated(data[c(sample, roi)]))
      stop("Multiple measurements per scan require unique ROI labels.", call. = FALSE)
    label <- authorized$privacy$label_col
    labels <- if (!is.null(label) && label %in% names(data)) data[!duplicated(ids), c(sample, label), drop = FALSE] else NULL
    if (!is.null(labels)) data[[label]] <- NULL
    data <- stats::reshape(data, idvar = sample, timevar = roi, direction = "wide")
    if (!is.null(labels)) data[[label]] <- labels[[label]][match(data[[sample]], labels[[sample]])]
    ids <- .canonical_imaging_privacy_ids(data[[sample]])
    mapped <- roster$privacy_ids[match(ids, roster$sample_ids)]
  }
  data[[patient]] <- mapped
  data <- data[order(mapped, ids, method = "radix"), , drop = FALSE]
  repeated <- anyDuplicated(data[[patient]]) > 0L
  if (scans == "error" && repeated) stop("Patients have several scans; choose scans = 'first' or 'mean'.", call. = FALSE)
  if (scans != "mean" || !repeated) {
    data <- data[!duplicated(data[[patient]]), , drop = FALSE]
  } else {
    groups <- split(seq_len(nrow(data)), data[[patient]])
    numeric <- names(data)[vapply(data, is.numeric, logical(1))]
    numeric <- setdiff(numeric, c(sample, patient, authorized$privacy$label_col))
    fixed <- setdiff(names(data), c(sample, patient, numeric))
    data <- do.call(rbind, lapply(groups, function(index) {
      row <- data[index[1L], , drop = FALSE]
      for (column in fixed) if (length(unique(data[[column]][index])) > 1L)
        stop("Non-numeric or label values disagree within a patient; choose scans = 'first'.", call. = FALSE)
      for (column in numeric) {
        value <- data[[column]][index]
        row[[column]] <- if (all(is.na(value))) NA_real_ else mean(value, na.rm = TRUE)
      }
      row
    }))
    # There is no single scan key for an averaged patient.
    data[[sample]] <- NULL
  }
  data <- as.data.frame(data[, c(patient, setdiff(names(data), patient)), drop = FALSE])
  rownames(data) <- NULL
  data
}
