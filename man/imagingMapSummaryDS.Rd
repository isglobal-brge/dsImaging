\name{imagingMapSummaryDS}
\alias{imagingMapSummaryDS}
\title{Release a frozen patient-gated voxel-map ROI summary}
\usage{imagingMapSummaryDS(handle_symbol, summary_id)}
\arguments{
\item{handle_symbol}{Authorized imaging handle symbol.}
\item{summary_id}{Administrator-registered public protocol identifier.}
}
\value{Only gated site means of fixed patient ROI measurements, or suppressed.}
\description{Revalidates the complete admitted roster, frozen protocol and map
checksums. Release counts distinct patients, averages repeated scans within a
patient and applies patient-count, diversity and dominance gates. No patient
rows, map values, geometry, file paths or exact counts leave the server.}
