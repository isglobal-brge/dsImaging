# Reinstated voxel radiomics in 0.7.0

The 0.6.1 voxel profile used invalid setting keys and ran scalar extraction.
0.7.0 reinstates that capability correctly: `voxel_map_firstorder_v1` invokes
`RadiomicsFeatureExtractor.execute(..., voxelBased=True)` and publishes private
`voxel_map_root` assets. Recompute historical voxel-labelled outputs; they are
not feature maps. The profile constructor retains its old first two arguments.
Never reinterpret an old table as a map. Drain/resubmit unfinished old jobs and
prepare `radiomics-cpu` again: its smoke test and runtime identity now include
voxel execution and NIfTI serialization. Use the standard imaging ASSIGN method; no ROI aggregate registration is needed.

## Analyst workflow after DSI login

```r
study <- dsImagingClient::ds.imaging.open(conns, resource = "images")
plan <- study$radiomics(
  masks = "masks", profile = "voxel_map_firstorder:v1",
  settings = list(
    kernel_radius = 2L, masked_kernel = TRUE, voxel_batch = 256L,
    parameters = list(
      featureClass = list(firstorder = c("Mean", "Entropy")),
      imageType = list(Original = list(), LoG = list(sigma = c(1, 2)))
    )
  )
)
plan$check() # all sites, settings/runtime fingerprints
run <- plan$submit()
run$wait()
dsImagingClient::ds.imaging.reference(conns, "maps", asset = run$status())
run$assign("roi")
dsBaseClient::ds.mean("roi$original_firstorder_Mean_mean", type = "both", datasources = conns)
```

The standalone `radiomics.extract`, `segment_and_extract`, and batched collection
APIs accept the same profile. Existing-mask and segmentation workflows both
work. `run$assign()` and `load_asset()` assign numeric ROI measurements, never map
arrays; use `ds.imaging.reference()` for opaque maps. No analyst file paths, patient
selectors, shell commands or arbitrary Python are accepted.

## Configuration and defaults

Profiles are bundled or administrator-installed YAML. `parameters` accepts the
official `setting`, `voxelSetting`, `featureClass`, `imageType` mappings. All
mapping keys/types/features/filter options pass the prepared PyRadiomics schema
before submission and again in the runner. Arbitrary settings are not ignored.
The explicit mappings replace feature/image selections; setting maps merge by
key. Explicit convenience fields take precedence over mappings; constructor
defaults yield to explicit mappings. General explicit
settings remove conflicting inherited filter-local values; explicitly supplied
filter mappings retain their own values. `bin_count` removes general bin width;
`bin_width` removes general bin count. Supply one binning convention.

| Field / official option | Profile default | Validation |
| --- | --- | --- |
| `voxel_based` | true for voxel profile; false for scalar profiles | logical; execution flag, never a `setting` key |
| `kernel_radius` / `voxelSetting.kernelRadius` | 2 (5×5×5 kernel) | positive integer; administrator cap 10 |
| `masked_kernel` / `maskedKernel` | true | logical; false includes surrounding image voxels and changes discretization support |
| `init_value` / `initValue` | 0 | finite number or string `"nan"`; used outside support |
| `voxel_batch` / `voxelBatch` | 256 | positive integer; administrator cap 4096 |
| `bin_width` / `setting.binWidth` | 25 | positive; convenience maximum 1e6; official mapping follows PyRadiomics schema |
| `bin_count` / `setting.binCount` | unset | positive integer |
| `normalize`, `normalizeScale`, `removeOutliers` | false, 1, unset | logical / positive numbers |
| `resampledPixelSpacing`, `interpolator` | unset, sitkBSpline | official mapping allows zero spacing to retain an input dimension; convenience `resampled_spacing` accepts three positive values |
| `featureClass` | all nondeprecated firstorder features | explicit class-to-feature sequences; null/empty enables all nondeprecated features |
| `imageType` | Original | all PyRadiomics image types and their schema-validated filter options |
| `selected_features` | all enabled outputs | exact output names; a missing selected map fails the case |

The complete general settings interface includes ROI size/dimensionality,
geometryTolerance/correctMask, label/label_channel, normalization/outlier removal,
resampling/interpolation/padding/preCrop, distances, force2D/dimension,
resegmentRange/Mode/Shape, sigma, wavelet/start_level/level, gradientUseSpacing,
LBP2D/3D parameters, voxelArrayShift, symmetricalGLCM, weightingNorm and gldm_a.
Use the official names inside `parameters$setting` or each image type's mapping.
Their remaining defaults are those of the pinned runtime (PyRadiomics 3.0.1);
the effective document, package versions and runtime fingerprint are retained.
Shape/shape2D are region descriptors: PyRadiomics has no voxel implementation
for them, so explicit voxel selection fails instead of silently omitting them.
The six voxel feature classes are firstorder, glcm, glrlm, glszm, gldm and ngtdm.

Image types include Original, LoG, Wavelet, Square, SquareRoot, Logarithm,
Exponential, Gradient, LBP2D and LBP3D. LoG requires explicit sigma values.
LBP2D requires scikit-image; LBP3D requires scipy/trimesh. They remain supported
configuration choices, with profile preflight failing until those optional
dependencies exist in the prepared administrator runtime. Nothing downloads at
analysis time. The minimal shared test runtime lacks those LBP dependencies;
LBP numerical parity has not been claimed.

The official [customization schema and voxel option semantics](https://pyradiomics.readthedocs.io/en/v3.0/customization.html)
and [extractor implementation](https://pyradiomics.readthedocs.io/en/stable/_modules/radiomics/featureextractor.html)
are the underlying definitions. dsImaging deliberately supplies a bounded batch
instead of the library's omitted-option default of one batch for the whole ROI.

## Private asset and geometry contract

Each sample has scalar float64 `.nii.gz` maps and per-map UInt8 support masks on the
source image's size, spacing, origin and direction. Without resampling this
embeds the exact cropped PyRadiomics map into the source grid. With resampling,
nearest-neighbour projection maps the extraction grid back to source voxel
centres; this avoids averaging feature values but is a grid projection, not
an inverse of image preprocessing. Outside projected processed/resegmented ROI
support, voxels have initValue. The extraction geometry is separately recorded. Filter-local labels are reflected
in each map's own support mask.
NIfTI affine precision is float32; geometry validation uses rtol 1e-6 / atol 1e-5.

The private `dsimaging_output_manifest.json` names every map and support file,
per-file SHA-256/size, exact sample membership, source image/mask hashes, source
and extraction geometry, settings fingerprint and ROI measurements. Published
provenance retains the immutable effective settings and runtime identity.
Signed SDK acceptance precedes publication. Validation checks membership,
confinement, every checksum, geometry and recomputed ROI statistics. Collection
publication requires all admitted cases; failed cases are never silently dropped.
Cached completion and reference resolution recheck map integrity. The reference
identity includes the map manifest and is revoked when bytes or metadata change.

An approved installed server package uses the existing version-1
`imagingResolveReference()` integration API. For `kind = "voxel_map_root"`,
`asset$voxel_manifest` contains the verified private descriptor. It supplies
complete roster/privacy metadata for habitat clustering or downstream models.
Consumers must retain results at the site, revalidate after staging and apply
their own disclosure controls. The resolver is never an aggregate method.

NaN is supported as a background value. SimpleITK replaces nonfinite NIfTI
values with zero when reading; consumers needing NaN must use a reader that
preserves it. The publisher reads raw float64 NIfTI voxels for ROI validation.
Nonfinite ROI measurements remain missing values in the assigned table;
standard DataSHIELD functions apply their usual missing-value handling.
PyRadiomics calculation errors fail extraction, including errors it normally
logs while leaving initValue in the result.

## Capability preparation and resource limits

Prepare once and register the image resource. Built-in resource limits work
without any options or per-study registration:

```r
dsImaging::prepare("radiomics-cpu", python = prepared_python)
```

Operators can adjust capacity limits for their installation when needed:

```r
options(dsimaging.voxel.limits = list(
  kernel_radius = 10L, voxel_batch = 4096L,
  input_voxels = 512 * 1024^2, output_bytes = 8 * 1024^3,
  memory_mb = 6144L, timeout_secs = 3600L
))
```

All six caps are administrator-adjustable positive integers. They are copied
into private job admission and do not alter the scientific fingerprint.
Settings exceeding caps fail rather than being silently clipped. Memory is a
per-process address-space ceiling plus the SDK memory request; timeout uses the
worker and SDK limits. Input-voxel and compressed-output budgets are checked.
Texture matrices and resampling can exhaust memory before reaching the input
voxel budget, so a failed allocation fails the whole case. Use OS/cgroup limits
and scheduler quotas to bound total site concurrency, staging and retained disk.
The registered radiomics concurrency group defaults to one active calculation.
Raising caps requires site capacity and worker configuration, not analyst approval.

Maps are patient-level image data and remain private. Their per-scan ROI
measurements become ordinary patient data frames through ASSIGN, using the
explicit repeated-scan rule. Standard dsBase functions provide cohort means,
quantiles and other summaries. There is no frozen protocol, overlap ledger,
dominance rule or extra distinct-value threshold. Patient rows, maps and
support masks never return to the client. See DISCLOSURE_CONTROL.md.

## Resource sizing and acceptance

Collection jobs process one admitted case each. Within a case, the runner calls
PyRadiomics one feature and one image-filter family at a time, writes float64
maps immediately, then frees that result. A family such as Wavelet still returns
its subbands together. `voxelBatch` bounds kernel calculation batches, not image
loading, filtered arrays or full output arrays. The implementation repeats
preprocessing per selected feature to bound the feature-result working set.
Allow roughly 8 bytes × source voxels per dense map array plus copies, image,
mask/support, filter arrays and texture matrices; compressed disk sizes are
not memory estimates. Whole-CT normalization/filtering still requires the image.

`tests/integration/voxel_benchmark.py` measures wall time and process peak RSS on
synthetic 256×256×96 CTs with 8k/64k/216k ROI voxels, radius 2, Mean/Entropy/GLCM
Contrast, and batches 256/32. `tests/testthat/fixtures/voxel_parity.py` compares
source geometry and all map values against independent direct PyRadiomics calls
on nonuniform synthetic inputs and the small public PyRadiomics lung1 sample.
No map is downloaded by an analyst. These tests validate integration and
serialization, not independent radiomics feature definitions or clinical utility.

See `tests/integration/voxel_analyst.R` for the separate runnable analyst script
and `voxel_study.R` for administrator setup/controller. The two-site DSLite test
uses real signed SDK acceptance, private references, dsBase summaries,
private ROI assignment checks and fresh-authorization recovery. DSLite is a
stand-in for Opal; simulated encrypted transport is not hardware confidentiality.

Measured on Linux x86_64, two ITK threads, 256×256×96 source, 25-HU bins:

| ROI voxels | Maps | Batch | Wall seconds | Peak RSS MiB |
| --- | --- | --- | --- | --- |
| 8,000 | Mean, Entropy, GLCM Contrast | 256 | 12.6 | 482 |
| 64,000 | same three | 256 | 69.0 | 475 |
| 216,000 | same three | 256 / 32 | exceeded 180-second test cap | not retained for failed process |
| 216,000 | Mean, Entropy | 256 | 23.7 | 477 |

These are synthetic sizing observations, not performance guarantees; the test
cap is intentionally lower than the default 3600 seconds. Failed runs publish
no maps. The public lung1 sample (12,582,912 source voxels; ROI 837) took about
5.6 seconds and 638 MiB for two first-order maps. Larger source grids increase
dense map memory even with a small ROI. Raising kernel radius, gray-level count,
filter count or enabled texture features can increase cost substantially.
