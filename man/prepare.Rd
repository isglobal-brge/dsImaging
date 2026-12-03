\name{prepare}
\alias{prepare}
\title{Prepare an optional imaging capability as an administrator}
\usage{
prepare(capability, python = NULL, library = NULL, install = FALSE,
  wheelhouse = NULL, variant = NULL, container = NULL,
  container_runtime = "docker", enable = FALSE, model = NULL,
  provision_model = FALSE)
}
\arguments{
\item{capability}{radiomics-cpu, segmentation-cpu, or segmentation-gpu.}
\item{python}{Existing interpreter; with install=TRUE, the CPython 3.11 base interpreter.}
\item{library}{A new virtual environment directory for install=TRUE.}
\item{install}{Explicitly install prefetched locked packages. Default FALSE.}
\item{wheelhouse}{Directory of artifacts matching the bundled hash lock.}
\item{variant}{Manifest variant; NULL selects the default.}
\item{container}{Locally installed image with immutable sha256 digest.}
\item{container_runtime}{docker or podman; validation never pulls.}
\item{enable}{Enable a successfully validated host runtime. Default FALSE.
Standalone runner containers remain disabled on the current dsHPC adapter.}
\item{model}{Optional list with provider and task from the administrator model registry.}
\item{provision_model}{Explicitly install the model from its pinned source recipe.}
}
\description{Adopts an existing locked runtime or explicitly creates a virtual environment
from prefetched artifacts. Runs an offline synthetic I/O/extraction validation and records
an immutable capability identity. Model downloads require provision_model=TRUE.
A validated standalone runner container remains disabled with reason
container_execution_unvalidated, even when enable=TRUE, until a validated
input/profile/staging/model mount contract is available. This administrator
function is not a DataSHIELD method.}
\value{A doctor status data frame. Detailed receipts remain site-local.}
\seealso{\code{\link{doctor}}}
