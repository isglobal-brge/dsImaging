\name{imagingProcessFoundationModelDS}
\alias{imagingProcessFoundationModelDS}
\title{Submit frozen CT foundation-model inference}
\usage{imagingProcessFoundationModelDS(request_encoded)}
\arguments{\item{request_encoded}{Encoded request containing handle, image_asset,
profile and optional alias. Research SimpleITK preprocessing is the server default.}}
\value{An opaque server-side workflow handle.}
\description{Approved ASSIGN method. Uses admitted CT and tumour seeds in LPS
millimetres, preprocesses and crops locally, and emits server-only 4096-feature
embeddings and frozen logistic-head risk. Only anonymous 50-cube tensors are
delegated. Real-weight numerical parity must be established separately.}
