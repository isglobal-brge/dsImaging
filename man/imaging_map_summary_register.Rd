\name{imaging_map_summary_register}
\alias{imaging_map_summary_register}
\title{Freeze a voxel-map ROI summary protocol (administrator only)}
\usage{
imaging_map_summary_register(summary_id, handle_symbol, map_asset,
  features, statistics = c("mean", "q25", "q50", "q75"),
  owner_env = parent.frame(), min_patients = 10L, min_distinct = 3L,
  max_fraction = 0.5)
}
\arguments{
\item{summary_id}{Public protocol identifier.}
\item{handle_symbol}{Authorized imaging handle in owner_env.}
\item{map_asset}{Opaque voxel_map_root asset identifier.}
\item{features}{Public feature names to freeze together.}
\item{statistics}{Fixed within-ROI statistics: mean, q25, q50, q75.}
\item{owner_env}{Server session environment containing the handle.}
\item{min_patients}{Minimum distinct patients, at least 3; default 10.}
\item{min_distinct}{Minimum distinct patient values, at least 3.}
\item{max_fraction}{Maximum single-patient share of absolute contributions,
no greater than 0.5. Zero totals and missing measurements are suppressed.}
}
\value{Invisibly the registered protocol identifier.}
\description{Registers a complete admitted roster and selected measurements.
Repeated scans are averaged within each patient before the site mean is
calculated. A persistent ledger refuses changed or overlapping registrations,
including aliases. This is a local administrator API, never a DataSHIELD method.}
