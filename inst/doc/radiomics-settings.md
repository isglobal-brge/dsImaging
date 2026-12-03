# Radiomics settings in 0.7.0

Every extraction uses one immutable effective parameter document. The server
reads the named bundled or administrator profile, applies the validated analyst
overrides, and writes canonical JSON containing `setting`, `imageType`,
`featureClass` and the selected output features. It validates that document with
the prepared PyRadiomics environment before submitting work. The runner verifies
the SHA-256 of those exact bytes, validates the PyRadiomics schema again, and
extracts scalar features or private voxel maps from those settings. Missing or modified snapshots fail
closed; there is no fallback to PyRadiomics defaults.

The public `effective_settings_hash` identifies scientific configuration only.
It contains no source paths, credentials, patient identifiers or input hashes.
Clients can compare it between sites before submission. The study preflight
projects the same value as `effective_settings_fingerprint` and binds it to the
submission. Runtime and source identities remain separate. Equal settings hashes
mean equal requested settings and output selection; they do not prove equal
inputs, software versions, clinical validity or IBSI conformance.

Supported overrides are `bin_width`, `normalize`, `force2D`,
`resampled_spacing` (exactly three positive values), `feature_classes`,
`image_types` and `selected_features`. An explicit bin width removes a base
profile's fixed bin count. Explicit scalar overrides also remove conflicting
filter-local settings so they cannot silently shadow the request. Selecting
feature classes enables all features in those classes; selecting image types
retains the named profile's settings for each retained filter. LoG requires
sigma values in that profile. Aerts v2 retains its fixed four-feature output
selection. Selected output feature names must exist in the extractor result;
missing names fail the complete collection, never drop rows silently.

Administrator YAML can change between submissions. Each submission takes a
content-addressed snapshot, and every batch of that generation uses the same
bytes even if the administrator edits or deletes the source YAML. The effective
hash is stored in the generation, runner summary and published provenance.
Administrator storage and permissions must retain these snapshots for queued or
recoverable generations. These private files are not analyst downloads.

The voxel-map profile and `voxel_based` / `kernel_radius` parameters are
reinstated. Schema 2 seals voxel execution, all four `voxelSetting` controls and
the source-grid map contract. The old schema-1 scalar fingerprints remain
unchanged. Explicit `parameters` mappings expose every official PyRadiomics
setting, feature selection and image/filter option. `bin_count`, `masked_kernel`,
`init_value` and `voxel_batch` are additional convenience overrides. Maps remain
private assets; see [voxel maps](voxel-maps.md) for all defaults and privacy rules.

Migration: resubmit unfinished pre-0.7 generations because they have no immutable
effective snapshot. Existing completed assets remain readable but cannot be
reused by the new scientific derivation identities. Overrides that previously
had no numerical effect now change extraction. In particular width 50 no longer
runs width 25. Recompute affected analyses and record the new hash. Six scalar
profiles remain; a profile name containing `ibsi` is a historical identifier,
not a certification of IBSI conformance.

The release integration test uses synthetic nonuniform CT values and independent
PyRadiomics parameter dictionaries for width 25/50, normalization, resampling,
force-2D texture extraction, filtered images, feature-class selection and output
selection. It compares all 264 resulting scalar values with `rtol=atol=1e-12`,
asserts sensitivity to the width/preprocessing changes, and rejects a tampered
snapshot. This tests the dsImaging settings path and serialization. It does not
independently validate PyRadiomics feature definitions.
