# IBSI and RIDER administrator preparation

These are administrator controls and data preparation scripts. Patient image
paths, DICOM identities, conversion audits and paired measurements remain at the
site. Analysts use the companion `ibsi-digital-phantom.R` and
`rider-test-retest.R` in dsImagingClient after login. Resources are ordinary
image/mask collections, with one `patient_id` per person per occasion, plus a
clinical/label data.frame. No study registration or new disclosure policy is
needed. Use the existing `radiomics-cpu` capability and its pinned environment;
the bundled profiles are configurable through the normal analyst `parameters`
mapping, feature selection and preprocessing overrides.

## Digital phantom

`technical_controls.py ibsi --source SOURCES --output EVIDENCE` verifies the
three pinned asset hashes, tests the official synthetic image (74 foreground
voxels, 2-mm spacing), and writes one row per reference feature/configuration.
`ibsi_benchmark.csv` contains the reference, published tolerance, native feature
name, explicit conversion, result, raw error, workbook difference, pass/fail or
exclusion reason. `ibsi_summary.csv` groups it; `ibsi_run.json` records versions,
source hashes and direct PyRadiomics versus dsImaging worker parity.

The official [IBSI reference workbook](https://ibsi.radiomics.hevs.ch/assets/IBSI-1-submission-table.xlsx)
is pinned by SHA-256 `3af20577b580f2161bd546e147338ff226abb1676488e2906f2ce908b7985710`.
Its H/I formulas first truncate the signed reference-minus-result difference
toward zero to the decimal position `2-floor(log10(abs(reference)))`, take the
absolute value, and compare with the supplied tolerance. A zero reference uses
zero decimals. Thus the many zero tolerances do not demand raw floating-point
equality with rounded published values. The harness reproduces that rule, with
no ad hoc epsilon and no conversion of acceptance tolerances to confidence
intervals. Attribution: Alex Zwanenburg and the IBSI contributors; phantom and
[manual v10](https://github.com/theibsi/ibsi-doc/tree/b952e71e9d40569e8a9ff3c740bc389c04dd6c28)
are CC BY 4.0. The separately hosted workbook has no verified embedded licence;
it is fetched by the administrator, not redistributed here.

The phantom needs no preprocessing: fixed bin width 1 retains its integer grey
levels, distance 1 uses Chebyshev neighbours, the GLCM is symmetric, and GLDM
alpha is zero. No normalization, resampling, filters or resegmentation are used.
`ibsi_digital_phantom_v1` provides the native 3D profile. Four native worker
configurations are checked: `force2D=false/true` crossed with direction-average
(`weightingNorm=null`) or matrix-sum (`weightingNorm=no_weighting`). On a whole
volume, `force2D=true` gives **2.5D** pooled in-plane matrices, not independently
averaged 2D slices. The harness additionally runs each slice separately and
averages features for both IBSI 2D modes. Shape uses 3D only. The 2D slice wrapper
is an administrator validation step, not an assertion that the current
single-volume worker performs slice averaging.

PyRadiomics Kurtosis is explicitly converted by subtracting 3 to IBSI excess
kurtosis. In this phantom only, raw-intensity statistics also equal their
histogram analogues. Symmetric GLCM dissimilarity equals DifferenceAverage and
sum variance equals ClusterTendency. Deprecated shape compactness features are
explicitly enabled in the harness, not silently added to the default profile.
Unsupported local intensity, IVH, distance-zone, advanced morphology and omitted
feature definitions have `excluded` rows. Clinical configurations A--E require
a different image and preprocessing agreement and are not claimed here. The
[PyRadiomics FAQ](https://github.com/AIM-Harvard/pyradiomics/blob/v3.0.1/docs/faq.rst)
explains resampling, binning and kurtosis differences; names containing `ibsi`
alone are not certificates of compliance.

Observed PyRadiomics 3.0.1 results: **394 pass, 1 fail, 92 excluded** among 487
reference rows. The failure is native `original_shape_LeastAxisLength`:
8.478109 vs 8.54, tolerance 0.05, workbook difference 0.06. Its covariance uses
divisor N; multiplying by sqrt(74/73), as for sample covariance, explains the
reference value. This diagnostic observation does not alter the native result.
The 101-row public client CSV contains distinct native 3D output names with
identity comparisons; it excludes transformed kurtosis and deprecated outputs.
One phantom remains one observation, so dsBase aggregate suppression is expected
in the analyst sample. No replicated phantom rows bypass the gate.

## RIDER paired data and statistics

`technical_controls.py rider --manifest PAIRS.csv --output EVIDENCE
--allow-frame-uid-mismatch --worker-parity` reads one row per patient:

```
patient_id,site,test_ct,test_seg,retest_ct,retest_seg
```

CT/SEG fields are local ZIP archives or DICOM directories. Paths may be relative
to the manifest. Optional `test_segment`/`retest_segment` choose segment numbers;
`--segment` supplies the default. `--profile` accepts any PyRadiomics YAML. The
default `rider_native_ct_v1` extracts 107 native Original-image features at
25-HU bin width, with native voxel spacing and HU, no resampling, normalization
or resegmentation. This is a declared new repeatability analysis, not a
replacement implementation of Balagurunathan's 219 in-house features.

Conversion uses physical DICOM orientation and per-frame **SOP references** to
place SEG pixels without interpolation. It checks patient, study, series,
orientation, spacing, dimensions, uniform CT slice positions and duplicate
references. The known current SEG/CT FrameOfReferenceUID mismatch is accepted
only with `--allow-frame-uid-mismatch`, after those checks; original UIDs are
preserved in `conversion.json`. The 0.001-mm geometry tolerance accommodates
rounded SEG decimal strings; it is configurable and recorded. Neither UIDs nor
source tags are edited. The sample maximum positional difference is 0.000003 mm.
Pair validation also checks equal kernel/thickness and ordered acquisition
timestamps within 60 minutes. `--max-interval-minutes` changes that scientific
design explicitly (0 disables timing validation).

Outputs:

* `images/PATIENT/{test,retest}/{image,mask}.nii.gz`: site-local resources.
* `rider_images_private.csv`: `patient_id,site,phase,image,mask` for resource setup.
* `rider_pairs_private.csv/.parquet`: one patient row, metadata and
  `test_original_CLASS_FEATURE`, `retest_original_CLASS_FEATURE` columns.
* `rider_repeatability.csv`: feature, complete-pair n, CCC, ICC(A,1), mean and SD
  of retest minus test, repeatability coefficient, and estimation status.
* `rider_run.json`: source/output hashes, conversions, profile hash, runtime
  versions and worker/direct parity. All of these are administrator evidence.

For x=test and y=retest, **Lin CCC** is
`2 cov_n(x,y)/(var_n(x)+var_n(y)+(mean(x)-mean(y))^2)`, with each empirical
variance/covariance divided by n. **ICC(A,1)** is the two-way absolute-agreement,
single-measurement ANOVA estimator
`(MSsubject-MSerror)/(MSsubject+(k-1)MSerror+k(MSsession-MSerror)/n)`, k=2.
Subjects and occasions define the two-way table; denominator degrees of freedom
are n-1, k-1 and (n-1)(k-1). The repeatability coefficient is
`1.96 sd_sample(y-x)`; systematic mean bias is reported separately. Feature-wise
complete pairs are used, with no imputation; n<2 and degenerate denominators
remain unavailable. These are mathematical definitions, not new release gates.
The analyst computes the same estimates from dsBase admitted means/covariances.

The real downloaded sample is one MSKCC patient's 5-mm LUNG pair, 6 min 52 sec
apart, with foreground counts 23,921 and 23,602. Both scans produced 107 features
and exact numerical agreement between the dsImaging worker and direct
PyRadiomics. Population CCC/ICC are **not estimable** from that one pair. The
published 66/219 features with CCC>=0.90 (Balagurunathan 2014,
DOI [10.1007/s10278-014-9716-x](https://doi.org/10.1007/s10278-014-9716-x)) uses
different features, reconstructions and historical masks; this job does not
present a matched denominator or claim its reproduction.

## Pod commands and complete-cohort eligibility

Use the prepared CPU radiomics environment (Python 3.11, PyRadiomics 3.0.1,
SimpleITK 2.5.8, NumPy 1.26.4; complete capability lock under
`inst/capabilities/locks/radiomics-cpu.txt`). No GPU is required.

```
export RAD_PYTHON=/path/to/prepared/radiomics/bin/python
export CONTROL_ROOT=/persistent/site-local/controls
bash controls_pod.sh ibsi
bash controls_pod.sh rider-plan
```

`prepare_rider_manifest.py` reads the pinned TCIA v3 digest (SHA-256
`6f3ccc78ce06e28e8dcb60c27b5f46d8dd5f6fa3e12e2834150ee4ac09944f0b`), obtains
actual DICOM tags using the case-sensitive NBIA endpoint
`getDicomTags?SeriesUID=...`, joins current CT/SEG by patient, study and series
number, then selects the requested kernel/thickness and interval. The converted
SEG's SOP references provide an additional check after downloading. The public
collection is [RIDER Lung CT](https://www.cancerimagingarchive.net/collection/rider-lung-ct/),
current images CC BY 4.0. Metadata caching and source archives are resumable.

An actual metadata-only scan of all 32 patients found **30 eligible 5-mm LUNG
pairs**. `RIDER-2539508879` has candidate acquisition dates two days apart;
`RIDER-2655999012` has only one selected reconstruction with a current matching
SEG. `selection_issues.json` records both; the plan exits nonzero rather than
silently changing the denominator. This is a source limitation, not a disclosed
patient result. To run the explicitly documented 30-pair available-reference
analysis on the pod:

```
bash controls_pod.sh rider-download --allow-incomplete-cohort
bash controls_pod.sh rider-run
```

For all 32, first resolve the date discrepancy and missing matched mask from
primary source evidence; do not rewrite dates or fabricate a mask. Alternate
kernel/thickness settings (`--kernel`, `--thickness`) are supported and must be
reported as different analyses. Explicit `--overrides` handles ambiguous UID
choices only when they still satisfy the chosen reconstruction and timing rules.
Already acquired data can instead use any reviewed `RIDER_MANIFEST` directly.
No additional CT or SEG images were downloaded for the full-cohort audit here.
The companion analyst script runs after the administrator admits test/retest
collections and labels as resources; it does not call these local-path CLIs.

Validation: run `python tests/testthat/fixtures/technical_controls.py` from a
source checkout in the radiomics environment. It checks the reference-precision
rule, an independently hand-calculated CCC/ICC example, missing/degenerate pairs,
oblique SOP-based frame placement, HU conversion and rejection of a physical
geometry mismatch even when the explicit FoR-UID exception is enabled.
