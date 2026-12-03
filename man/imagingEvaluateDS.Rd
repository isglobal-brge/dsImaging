\name{imagingEvaluateDS}
\alias{imagingEvaluateDS}
\title{Evaluate an approved frozen score at one site}
\usage{imagingEvaluateDS(handle_symbol, evaluation_id, metric = "auc")}
\arguments{
\item{handle_symbol}{Initialized imaging handle.}
\item{evaluation_id}{Administrator-approved public evaluation identifier.}
\item{metric}{One of \code{"auc"}, \code{"cox_score"}, \code{"cox_group"}, \code{"c"}, or \code{"km"}.}
}
\value{A list of allowlisted aggregate fields with status \code{"ok"}, or generic \code{"suppressed"} status. Authorization or immutable-source failures are generic errors.}
\description{DataSHIELD aggregate method with no analyst-controlled rows, columns, outcomes, scores, thresholds or time grid. Authorization and source content are verified on every request.}
\details{
Binary AUC counts case-control score ties as one half and uses the DeLong placement variance; one is the adverse endpoint. Harrell C uses \code{survival::concordance} with \code{reverse=TRUE}, \code{timewt="n"}, \code{timefix=FALSE}; exact score ties receive half credit, event-event time ties are excluded, and an event precedes censoring at the same time. Its SE is the infinitesimal-jackknife SE. Probability confidence intervals are normal Wald intervals truncated to [0,1].

Cox uses Efron event ties, exact duration ties, and Wald inference. Continuous-score HR is per one probability unit; binary HR compares risk strictly above the frozen cutpoint to risk at or below it. The \code{se} field for Cox is SE(log HR), and \code{log_hr} is returned explicitly. No model objects, coefficients for patient rows, residuals or baseline hazards are released.

KM returns only survival probabilities rounded to the fixed step, at the registered grid, for the two fixed risk groups. Each nonzero interval event count and censor count must pass the event gate; remaining risk sets and groups must pass size gates. No counts, actual event times, confidence bands, risk tables or censor marks are returned. Failure of any cell suppresses the complete KM result.

Minimum cases and controls gate AUC. All survival metrics require minimum group size and events separately in both fixed risk groups. Current node subset/tabulation floors override weaker frozen thresholds under every trust profile. Repeated calls use the identical persistent contract; changing registration or overlapping rosters is prohibited.
}
\seealso{\code{\link{imaging_evaluation_register}}}
