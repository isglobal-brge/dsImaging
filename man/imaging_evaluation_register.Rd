\name{imaging_evaluation_register}
\alias{imaging_evaluation_register}
\title{Freeze a server-owned foundation-model evaluation}
\usage{
imaging_evaluation_register(handle_symbol, evaluation_id, risk_asset,
  outcomes, id_col = "sample_id", endpoint_col = "endpoint",
  time_col = "time", event_col = "event", cutpoint = 0.460321433153684,
  time_grid = NULL, protocol_id = "pai_ct_validation",
  eligibility = c("complete", "pai_730d"), time_unit = "days",
  policy = list(), owner_env = parent.frame())
}
\arguments{
\item{handle_symbol}{Initialized imaging handle in \code{owner_env}.}
\item{evaluation_id}{Public identifier used by analysts.}
\item{risk_asset}{Published foundation-model asset id or alias.}
\item{outcomes}{Administrator-owned data.frame with exactly one row per admitted patient.}
\item{id_col}{Admitted sample identifier column.}
\item{endpoint_col}{Binary adverse endpoint column, coded zero or one.}
\item{time_col,event_col}{Complete duration and event indicator columns; both may be NULL for an AUC-only contract.}
\item{cutpoint}{Frozen probability threshold; high risk means strictly greater.}
\item{time_grid}{Up to twelve strictly increasing positive KM times; NULL disables KM.}
\item{protocol_id}{Prespecified public protocol identifier, shared across sites.}
\item{eligibility}{\code{"complete"} retains every row; \code{"pai_730d"} removes event-free durations below 730 days and defines adverse outcome as duration strictly below 730 days. The same eligible roster is used for all metrics.}
\item{time_unit}{Public unit identifier; Pai eligibility requires days.}
\item{policy}{List with \code{min_cases}, \code{min_controls}, \code{min_group}, \code{min_events}, \code{km_probability_step}. Defaults are 10, 10, 10, 5 and .05. Count gates are at least three and current node floors always apply. Probability steps divide one and lie between .05 and .25.}
\item{owner_env}{Server environment owning the authorized imaging handle.}
}
\value{Invisibly the public evaluation identifier.}
\description{Administrator-only registration; deliberately absent from the DataSHIELD method allowlist. It freezes roster, outcomes, model asset, eligibility, cutpoint, KM grid and disclosure policy in the persistent asset database.}
\details{Registration is idempotent only for an identical contract. One contract is allowed per dataset, and overlapping patient rosters under new dataset identifiers are refused. Session termination and new handles do not reset this ledger. All outcomes and risk data stay server-side. The publication must be an admitted foundation-model embedding asset with one observation per patient.}
\seealso{\code{\link{imagingEvaluateDS}}}
