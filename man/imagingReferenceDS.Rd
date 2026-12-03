\name{imagingReferenceDS}
\alias{imagingReferenceDS}
\title{Assign a complete imaging input reference}
\usage{imagingReferenceDS(handle_symbol, asset = "images")}
\arguments{\item{handle_symbol}{Authorized server imaging handle symbol.}
\item{asset}{Source asset name or opaque derived asset ID.}}
\value{Opaque session reference for assignment only.}
\description{Binds a complete admitted collection to a revocable server reference.
No paths, credentials, patient IDs or image bytes are included in the visible object.}
