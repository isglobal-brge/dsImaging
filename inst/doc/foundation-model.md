# Frozen Pai CT foundation model

`foundation-model` is an optional administrator-prepared capability. After
ordinary DataSHIELD login, the analyst uses the same study plan lifecycle as
radiomics and segmentation:

```r
study <- dsImagingClient::ds.imaging.open(datasources = conns, resource = "images")
plan <- study$foundation_model(profile = "pai_ct_research_sitk_v1")
plan$check()
run <- plan$submit()
run$wait()
run$assign("embeddings")
```

Submission repeats the readiness and scientific-settings check at every site.
The resulting workflow yields an opaque server-side `embedding_table` asset;
assignment creates an ordinary server-side data.frame. No model path, weight
URL, runner name, YAML or raw job specification is accepted.
Its `features.csv` has one row per admitted case, `feature_0001` through
`feature_4096`, `risk_score` and `risk_group`. Neither images nor these rows are
aggregate results. Approved per-site evaluation consumes the score locally.

The source metadata must contain the admitted sample identifier column,
`modality="CT"`, `seed_role="tumour_seed"` or `"tumour_centroid"`, and finite
`coordX`, `coordY`, `coordZ` in **LPS millimetres**. Metadata bytes, image bytes,
sample membership and the collection seal are checked against admission. Inputs
must be native CT volumes such as NIfTI/NRRD: validated site-local conversion
must precede use of DICOM. A lung/organ centroid is not a tumour seed. For RADIO,
the known `Heart` SEG label does not establish either tumour or heart identity;
curated segment identity and CT geometry must be reviewed locally.

## Immutable profiles

`pai_ct_research_sitk_v1` is the server default and the released-feature parity
profile. It follows the [2023 research dataset](https://github.com/AIM-Harvard/foundation-cancer-image-biomarker/blob/d1bdf822a6e9d67ab54fe9752f5326aefbcbcc40/fmcib/datasets/ssl_radiomics_dataset.py),
[resampler](https://github.com/AIM-Harvard/foundation-cancer-image-biomarker/blob/d1bdf822a6e9d67ab54fe9752f5326aefbcbcc40/fmcib/datasets/utils.py)
and [extraction configuration](https://github.com/AIM-Harvard/foundation-cancer-image-biomarker/blob/d1bdf822a6e9d67ab54fe9752f5326aefbcbcc40/experiments/extract_features.yaml):

1. Read the native CT as float32 HU with SimpleITK.
2. Linearly resample the full volume to 1 mm using the native origin and
   direction, size `round(size * spacing)`, and outside value -1024 HU.
3. Convert the LPS physical seed to continuous voxel indices and truncate
   toward zero. Slice from `center-25` to `center+25` with SimpleITK.
4. Orient the patch to LPS and obtain a channel-first z,y,x array.
5. Symmetrically pad raw HU with zero to 50 cubed, then normalize as
   `(HU+1024)/3072`, without clipping. Padded zero HU becomes 1/3.

Floating-point resampling is an explicit reconstruction choice validated on
four retained released rows. The original conversion command, extraction
environment and device/batch are not recorded with those tables. The IDC
notebook loads precomputed tables copied from Pai; its unpinned package install
does not identify their generating pipeline. See [the provenance and rerun
procedure](../../pod/README.md). Upgrade dsImagingClient alongside the server to admit the new profile;
older clients reject its identifier. Both updated components default to it.

`pai_ct_historical_a21` retains FMCIB 0.0.1a21's **package** transform sequence;
it is not the generating recipe for the released feature tables:

1. ITKReader and channel-first layout.
2. MONAI Spacingd to 1 mm, bilinear interpolation, align_corners=True,
   diagonal=True, historical default border padding.
3. Clip HU to [-1024,3072], then scale to [0,1].
4. Orient to LPS; convert the LPS seed through the image affine and truncate
   voxel coordinates toward zero; clamp the 50-cube crop to the image.
5. Transpose axes `(0,3,2,1)`, then symmetrically zero-pad to `(1,50,50,50)`.

`pai_ct_current_1f1c0c8` retains the package API at upstream commit
`1f1c0c8725c110c9c70cb466467a55e3160760c9`: normalize as `(HU+1024)/3072`
without clipping **before** 1 mm linear resampling with zero padding; retain
the same orientation/crop/transpose/pad sequence. The two profiles have
different immutable preprocessing hashes and must never be pooled as if they
were one frozen model/preprocessing combination.

The ResNet50-derived encoder uses one input channel, widen_factor=2,
conv1_t_stride=2 and feed_forward=False, giving 4096 features. Parameters are
loaded from the verified checkpoint and missing/unexpected keys fail closed.
Inference uses eval/inference mode. The frozen logistic head consumes those
4096 values in their original numeric order. Class 1 is survival probability;
death risk is its complement. High risk is strictly greater than
0.460321433153684 (one minus the released HarvardRT median).

`pai_ct_synthetic_v1` is available only in the explicitly prepared `synthetic`
runtime. A tiny fixed 8-channel pooled network and frozen 4096-output layer
exercise contracts without Torch. It accepts a bounded, unit-spacing,
axis-aligned JSON CT fixture, not real clinical images. It has no clinical or
real-weight numerical validity and is labelled `standin=TRUE` in provenance.

## Administrator preparation

Copy the reviewed recipe `capabilities/recipes/fmcib-pai-ct-v1.json` into the
protected `<models>/sources/fmcib/pai-ct-v1.json`; configure local `file:` URLs
when using already obtained weights. Existing `install_model("fmcib",
"pai-ct-v1")` installs and pins a complete bundle. The verifier independently
enforces exact audited encoder/head sizes and digests, so a recipe cannot
substitute another model under this task name.

| Artifact | Source | Licence | Bytes | SHA-256 |
| --- | --- | --- | ---: | --- |
| Encoder | [Zenodo 10528450](https://doi.org/10.5281/zenodo.10528450), identical to historical a21 Dropbox bytes | CC BY 4.0 at Zenodo | 738451713 | `8cc92ec452d1099a6de6bbfdb9e124c79d750e513a86ce6be6d91d187aca4bc2` |
| `task3.pkl` | [Authors' head URL](https://www.dropbox.com/s/77zg2av5c6edjfu/task3.pkl?dl=1) | No separate published head terms; no redistribution permission inferred | 81638 | `cc9302aee752c2ebe8289e1456da49dc258fb26ef8d2ec2645b05889f29e4da9` |

The code recipe contains metadata, not weights. Confirm head permissions before
redistributing a model bundle. FMCIB's code licence, Zenodo's encoder licence,
MHub wrapper metadata and dataset licences are distinct.

Use the supplied CPU wheel inventory/lock to provision a CPython 3.11 runtime,
then run:

```r
prepare("foundation-model",
  python = "/opt/pai/bin/python", variant = "pai-cpu",
  model = list(provider = "fmcib", task = "pai-ct-v1"), enable = TRUE
)
```

The prepared runtime pins Torch 2.5.1+cpu, MONAI 1.4.0, ITK 5.4.0 and
SimpleITK 2.2.1. It is an
explicit compatibility runtime, not a claim that the entire historical runtime
has been recovered. `prepare()` validates the runtime/model inventory but does
not establish clinical or per-case numerical parity. Before clinical replication,
run the source checkout's `pod/run_pai_parity.py --mode research` on the retained
public samples with feature `atol=rtol=1e-4` and absolute risk tolerance `1e-5`.

For bounded tests only:

```r
prepare("foundation-model",
  python = Sys.which("python3"),
  variant = "synthetic", enable = TRUE
)
# The analyst must explicitly choose profile="pai_ct_synthetic_v1".
```

The real default is never silently replaced by the synthetic network. Changing
an installed capability requires draining old jobs and deliberately preparing
the new runtime; runner registration preserves SDK package ownership.

## Delegation and publication

Preprocessing runs **inside the data site** on the full admitted volume through
the final 50-cube. Cropping before full-volume resampling can alter grid/edge
values, so this order preserves the scientific transform while minimizing what
travels. The delegated file contains only little-endian float32 patch voxels,
fixed tensor dimensions, content hashes and fresh random per-job tokens. It has
no DICOM header, original filename, patient ID, physical origin or seed
coordinate. The inverse mapping stays in a private local context. Tumour patch
voxels remain sensitive medical data; minimisation does not make them public.
The SDK descriptor sets `minimised=TRUE`; its optional crop vector declaration
is omitted because dsHPC 0.5.0 rejects that vector after its JSON round trip.
The domain's immutable tensor contract independently verifies the 50-cube size.
Trusted delegation requires an approved recipient; confidential mode additionally
requires the dsHPC encrypted/signed execution policy. The simulated verifier is
test evidence only and establishes no hardware confidentiality.

Encoder/head/manifest/registry are separate typed SDK inputs. Model material is
not patient data. The worker reconstructs the bundle from staged files and
re-verifies its registry pin and every file; it never consults site source paths
or downloads weights. The v2 publisher checks exact pseudonym roster, all 4096
finite features, [0,1] risk, fixed risk group, profile/model provenance and current
admitted coverage before restoring case IDs inside a protected site asset.
SDK signed completion is necessary before publication. Publication uses the SDK
idempotency key and an atomic ledger; a replay with changed worker outputs,
published bytes or asset identity fails closed.

Two model hashes have different purposes: `model_manifest_sha256` pins the
site's complete installed recipe including local installation metadata;
`model_content_sha256` identifies the same frozen architecture/weights/head
across sites without installation dates or mirror paths. Meta-analysis uses the
portable content identity together with profile/estimand identity, while local
validation retains the complete manifest pin.
