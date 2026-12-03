\name{imagingResolveReference}
\alias{imagingResolveReference}
\title{Resolve an imaging reference in a trusted server package}
\usage{imagingResolveReference(reference_symbol, owner_env)}
\arguments{\item{reference_symbol}{Server reference symbol.}
\item{owner_env}{Explicit DataSHIELD session environment.}}
\value{Private version-1 contract containing admitted records, privacy roster,
backend and asset descriptor. Never return this list to an analyst.}
\description{Same-site integration API for trusted DataSHIELD packages. Revalidates
admission and revocation without Python or compute. Consumers verify staged hashes
and versions, resolve again after reading, and enforce their own disclosure policy.
See installed reference-contract.md. This is not a DataSHIELD method.}
