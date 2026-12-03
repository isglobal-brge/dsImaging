# Plug-and-play migration (0.7.0 development, 3 December 2026)

- Refresh the ordinary platform method declarations from DESCRIPTION. Remove
  `imagingEvaluateDS` and `imagingMapSummaryDS` from persisted old allowlists.
  The administrator registration functions and their client evaluation helpers
  have been removed; use assigned data with dsBase/dsSurvival instead.
- Existing evaluation and voxel-summary ledgers are retired and are removed
  when the asset catalog is opened. Reconstruct statistical analyses from
  assigned imaging data and authorized clinical tables. Asset/publication
  catalogs and the parity merges remain intact.
- Remove `dsimaging.nfilter.*`, `default.dsimaging.nfilter.*`, and privacy-profile
  settings. Only standard dsBase `nfilter.*` / `default.nfilter.*` apply. Exact
  admitted metadata counts replace buckets; zero table cells are allowed.
- Assignment now includes the patient key and returns one patient per row.
  Repeated scans default to the smallest sample ID; use `scans = "mean"` or
  `scans = "error"` explicitly. Dose ROIs become wide columns. Update old code
  expecting scan rows, long ROI rows, or only the requested feature columns.
- `datasources = NULL` uses DSI default connections. `newobj` is supported for
  assignment destinations; positional `conns` and `symbol` remain compatible.
- Summary functions support combine/split/both. Metadata, labels and inventories
  default to combine; use `type = "split"` for the previous per-site shape. Standard statistic wrappers
  preserve dsBase objects; metadata and wrappers extending upstream functions
  without both use `Study.Specific` / `Combined`. Quantile pooling follows
  dsBase's approximation. Resource summaries return values instead of printing.
- `prepare()` enables successfully validated capabilities by default. Existing
  model weights/profiles and Pai research preprocessing remain unchanged.
  Re-prepare radiomics after updating its scripts to admit Dice/HD95 support.
