\name{imagingPlanCheckDS}
\alias{imagingPlanCheckDS}
\title{Check a radiomics plan before submission}
\usage{imagingPlanCheckDS(request_encoded)}
\arguments{\item{request_encoded}{B64 JSON containing handle, operation,
profile and segmenter.}}
\value{Public readiness flags, reason code, profile and effective settings/runtime
fingerprints. No paths, source identities, patient counts or credentials.}
\description{Read-only preflight for an authorized study. Does not launch Python,
download runtimes or create jobs. Submission rechecks readiness and the agreed
effective settings fingerprint.}
