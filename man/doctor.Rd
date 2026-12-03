\name{doctor}
\alias{doctor}
\title{Inspect administrator-managed imaging capabilities}
\usage{doctor(capability = NULL, validate = FALSE, details = FALSE)}
\arguments{
\item{capability}{Optional capability identifier; NULL inspects all.}
\item{validate}{Rerun the offline synthetic validation of prepared runtimes.}
\item{details}{Include private receipts and diagnostics.}
}
\description{Default inspection uses only R and filesystem metadata. It never starts
Python or dsHPC and never installs dependencies. Validation is an explicit administrator
action. Each state distinguishes configured, installed, validated, enabled and model_ready.}
\value{A state data frame, or a list of status and private receipts for details=TRUE.}
\seealso{\code{\link{prepare}}}
