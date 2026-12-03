# Analyst acceptance functions. Run after connecting through DSI and after
# administrator setup. These functions use only exported client APIs.
# The foundation fixture is a SYNTHETIC STAND-IN, with no clinical claim.

radiomics_submit <- function(conns) {
  study <- dsImagingClient::ds.imaging.open(conns, resource = "images", symbol = "img")
  plan <- study$radiomics(masks = "masks", profile = "aerts_signature:v2",
    settings = list(bin_width = 25), batch_size = 2L)
  checked <- plan$check()
  stopifnot(checked$ready, checked$scientific_agreement)
  list(study = study, run = plan$submit())
}

radiomics_complete <- function(conns, run) {
  status <- run$status()
  stopifnot(all(vapply(status, function(x) identical(x$state, "PUBLISHED"), logical(1))))
  run$assign("features")
  reference <- run$reference()
  list(status = status, reference = reference,
    shared_outputs = dsHPCClient::ds.hpc.outputs(conns, reference$tracking_ids))
}

foundation_submit <- function(conns) {
  dsImagingClient::ds.imaging.init(conns, resource = "images", symbol = "img")
  dsImagingClient::ds.imaging.foundation_model(conns, handle = "img",
    profile = "pai_ct_synthetic_v1", symbol = "foundation_run")
}

foundation_status <- function(conns, run) {
  dsImagingClient::ds.imaging.workflow.status(conns, run)
}

# The administrator freezes this evaluation after the score is published.
foundation_evaluate <- function(conns, evaluation_id = "synthetic_validation") {
  estimates <- list(
    auc = dsImagingClient::ds.imaging.auc(conns, evaluation_id),
    hr = dsImagingClient::ds.imaging.cox(conns, evaluation_id, type = "group"),
    hr_score = dsImagingClient::ds.imaging.cox(conns, evaluation_id, type = "score"),
    c = dsImagingClient::ds.imaging.concordance(conns, evaluation_id),
    km = dsImagingClient::ds.imaging.km(conns, evaluation_id))
  stopifnot(all(vapply(estimates, length, integer(1)) == length(conns)),
    all(vapply(unlist(estimates, recursive = FALSE), function(x)
      identical(x$status, "ok"), logical(1))))
  meta <- lapply(estimates[c("auc", "hr", "hr_score", "c")], function(x)
    list(fixed = dsImagingClient::ds.imaging.meta(x, "fixed"),
         random = dsImagingClient::ds.imaging.meta(x, "random")))
  list(estimates = estimates, meta_analysis = meta)
}
