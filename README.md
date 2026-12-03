# dsImaging 0.7.0 — for DataSHIELD administrators

dsImaging connects a released imaging collection to a DataSHIELD profile. Images,
masks, embeddings and patient measurements stay at the site; analysts work through
[dsImagingClient](https://github.com/isglobal-brge/dsImagingClient) and ordinary dsBase.
The data manager prepares the collection in the
[dsImaging manager](https://github.com/isglobal-brge/dsimaging-admin).

## Choose a prepared profile

Select a Rock or Armadillo image with dsImaging 0.7.0 and the capabilities your
analysts need. Use its immutable image digest as the platform profile.

| Flavour | Use |
| --- | --- |
| `resource-file` | Mounted filesystem collections, metadata and private image references; no Python needed |
| `resource-s3-parquet` | S3 access through Paws and Parquet through Arrow |
| `radiomics-cpu` | QC, PyRadiomics and patient feature tables, with dsHPC 0.5.0 |
| `segmentation-gpu` | MONAI/CUDA runtime; the deployed GPU and selected model must be validated |

Threshold segmentation, LungMask, TotalSegmentator and foundation-model
capabilities can also be prepared in custom images. The supplied
[build recipes](deployment/README.md) are not published image tags. A prepared
site image includes its worker, writable local state and validated runtimes;
`prepare()` is for image builders and custom installations, not an analyst step.

## Create the Resource

1. Ask the manager for the **Resource** screen's project, name, URL, identity
   and secret, or its private settings JSON. Keep reader credentials private.
2. In Opal, select the prepared Rock profile and paste those fields into the
   resource form, or use **Released imaging collection** with the settings JSON.
   For Armadillo, upload the protected collection descriptor and use the generated
   raw-object URL and `dsimaging-collection:1` format.
3. Grant the analyst Resource-use permission and the intended profile. Mount a
   filesystem collection read-only at the same absolute path on compute nodes.
   S3 nodes need network access and reader credentials or a prepared SDK role/profile.
4. Check the installed profile locally with `dsImaging::doctor(validate = TRUE)`.
   Confirm the platform's effective ASSIGN/AGGREGATE methods match `DESCRIPTION`.

The Resource pins one released revision; it does not follow `current.json`.
There is no registry mount or per-study, operation, roster or analysis setup.
Keep clinical covariates in the normal clinical table; imaging metadata contains
imaging identifiers and, optionally, one declared label.

## Two node policies

**Shared tracking and reuse:** `dshpc.queue_visibility = "shared"` is the default.
Other authenticated analysts can enumerate every logical workflow on that node,
its coarse state and neutral kind, and assign opaque reusable references. Paging
reveals the exact number of workflows, never the number of patients or private
execution jobs. `"scoped"` disables the entire shared tracking/result/assignment
surface; it does not create an authenticated per-analyst catalogue. Independently,
analysts authorized for the same collection can list and reuse its active global
assets server-side. The queue option does not isolate that asset catalogue.
Separate incompatible trust domains with separate stores and OS identities.

**Optional admin key:** remote administrative operations are off by default.
Enabling them introduces a node-wide bearer secret, allowing its holder to control
jobs through the DataSHIELD transport. Prefer an operator-only profile. dsHPC
supports a private rotating SHA-256 key file; dsImaging's separate model-install
and collection-cancel methods currently read `dshpc.admin_key` only. A hash file
alone leaves those imaging methods disabled. Keep keys out of analyst scripts.

The [administrator article](vignettes/articles/administrator.Rmd) covers exact
resource fields, defaults, key-file rotation and custom installation. The
[disclosure contract](DISCLOSURE_CONTROL.md) states every remote method's boundary.
[NEWS](NEWS.md) contains migration instructions.

Build this documentation locally from the checkout with
`Rscript tools/build-docs.R` after installing pkgdown, knitr and rmarkdown.
The build uses precomputed articles and does not deploy.
