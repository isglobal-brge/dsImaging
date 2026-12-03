# Optional capabilities in dsImaging 0.7.0

An ordinary R install is a core-only install. `configure` checks bundled manifest
and lock files. It does not create state directories, change permissions, alter
R profiles, install R/Python packages, download Python/uv, or invoke a system
package manager. Loading the namespace and querying capabilities do not run
Python or start dsHPC. Old `DSIMAGING_SKIP_*_PROVISION` flags are unnecessary.

The resource core supports authorized file/CSV collections and opaque image/asset
references without Python, Arrow, S3, or dsHPC. S3 and Parquet require their optional
R adapters. Execution requires dsHPC plus an explicitly prepared capability. See
`reference-contract.md` for downstream package consumption and the deployment
recipes for platform flavours. Installing dsImaging does not authorize methods in
a platform profile.

The capability IDs are stable public names:

| Capability | Bundled variants | Required model |
| --- | --- | --- |
| `radiomics-cpu` | PyRadiomics 3.0.1, NumPy 1.26.4, pandas 2.2.3, PyArrow 19.0.1 and exact transitive closure | None |
| `segmentation-cpu` | `threshold` (default, no Torch); `monai-cpu` (MONAI 1.4.0, Torch 2.5.1+cpu) | MONAI variant only |
| `segmentation-gpu` | `monai-cuda124` (MONAI 1.4.0, Torch 2.5.1 and explicit CUDA 12.4 closure) | Pinned MONAI bundle |
| `foundation-model` | Reserved ABI slot; no executable adapter | Unavailable |

Locks are supported for CPython 3.11 on Linux x86_64. Every package is exact and
every selected wheel/source artifact has an upstream SHA-256. The actual Python
patch version, executable bytes, installed distribution bytes, capability scripts,
lock and model digest enter the prepared runtime identity. An existing environment
may contain extra packages: they do not enter a capability's identity and do not
satisfy missing locked packages. Treat prepared runtime directories as immutable;
create a new runtime when upgrading. Exact artifact locks are in `capabilities/locks`
and matching JSON inventories contain the official source URLs and sizes.

Administrator examples (not DataSHIELD methods):

```r
# Adopt an existing locked runtime without changing it.
options(dsimaging.analysis.home = "/srv/site-imaging")
dsImaging::prepare("radiomics-cpu", python = "/srv/runtimes/radiomics/bin/python",
                   enable = TRUE)
dsImaging::doctor()                         # R-only status, no execution
dsImaging::doctor("radiomics-cpu", validate = TRUE) # explicit offline smoke

# Or install into a new directory from already prefetched locked artifacts.
dsImaging::prepare("radiomics-cpu", python = "/usr/bin/python3.11",
                   library = "/srv/runtimes/radiomics-immutable",
                   install = TRUE, wheelhouse = "/srv/locked-artifacts",
                   enable = TRUE)

# CPU threshold has no Torch or model requirement; it can share the same
# read-only environment when its locked subset is present.
dsImaging::prepare("segmentation-cpu", variant = "threshold",
                   python = "/srv/runtimes/radiomics/bin/python", enable = TRUE)

# Learned segmentation requires both its exact runtime and a verified bundle.
dsImaging::prepare("segmentation-gpu", python = "/srv/runtimes/monai-cu124/bin/python",
                   model = list(provider = "monai", task = "approved_bundle"),
                   enable = TRUE)
```

`prepare()` defaults to `install=FALSE` and `enable=FALSE`. Installation requires
an existing CPython interpreter and a prefetched directory; it cannot download or
resolve a new dependency version. Existing runtime directories are never overwritten.
The artifact prefetch tool in `tools/` requires `--download` and enforces a byte
budget. The separate build lock pins the PyRadiomics/docopt source build tools;
source builds also need an administrator-supplied C toolchain and Python headers.
A locally installed standalone runner container can be inspected with
`container="registry/image@sha256:<64 hex>", container_runtime="docker"`.
The container must pass the same offline probe and contain the selected lock;
validation uses `--pull=never` and `--network=none`. It remains `enabled=FALSE`
and `ready=FALSE` with reason `container_execution_unvalidated`, including when
`enable=TRUE` is requested. The current dsHPC 0.4 adapter has no validated mount
contract for admitted inputs, effective profiles, staging and model roots.
Standalone container execution is deferred to that adapter migration. Unattested
legacy container-image options are rejected, and an attested image cannot enable
execution by overriding this gate. No bundled image digest is claimed. GPU
validation requires an available approved CUDA device. Platform flavour images
execute their installed Python as a host runtime within that platform; this
standalone runner-container restriction does not disable those host environments.

States are distinct. `configured` means a preparation receipt exists; `installed`
means the locked runtime was found and its executable remains available;
`validated` means the pinned manifest and the smoke-tested runtime files are still
current; `enabled` records administrator approval; `model_ready` requires the
selected verified model when the variant needs one. `ready` additionally requires
a supported execution route. A validated standalone runner container has no
supported execution route in the current adapter. Disabled, missing, changed,
reserved, and model-missing states have
safe reason codes. A runner YAML or a historical `.dsimaging_ready` marker proves
none of these. Container status is an attestation from the last local-image check;
run `doctor(validate=TRUE)` after image/runtime changes. For local runtimes, the
read-only check compares interpreter hash, distribution metadata hashes and file
size/mtime against the attestation; a full `doctor(validate=TRUE)` rehashes runtime
bytes. Administrator-controlled files are a trust boundary, not an adversarial
filesystem attestation service.

Radiomics validation constructs an independent synthetic image/mask, reads/writes
NIfTI, extracts known first-order features, and writes/reads the actual Parquet
output. Threshold validation runs segmentation on a synthetic volume. MONAI
validation executes a tiny untrained network on the required CPU/GPU and tests
NIfTI/Parquet I/O; it does not establish a model's scientific performance. Model
recipes use the existing complete-bundle verifier with provider/version, licence,
source, size, SHA-256 and provider-specific runtime bindings. `provision_model=TRUE`
is the only prepare option that explicitly permits a model download. Normal
inference revalidates the exact registered bundle and prohibits provider downloads.

Public capability/model discovery reads receipts and verifies pinned model files
in R. It returns software names, states, reason codes and scientific/runtime
fingerprints. No interpreter path, source URL, model recipe, source image hash,
credential, patient identifier or diagnostic is returned. `doctor(details=TRUE)`
is a local administrator report. Capability/profile agreement is checked by the
analyst study before submission; submission checks readiness again. The selected
capability identity excludes other capabilities, so adding segmentation does not
invalidate a radiomics-only workflow.

The previous broad installer advertised many optional scripts without a verified
closure. RT conversion/dose, WSI, QC visual output, LungMask, nnU-Net and
TotalSegmentator remain unavailable under these bundled 0.7.0 capabilities.
Their scripts are retained for future reviewed manifests; a YAML filename does
not enable them. MONAI is the initial locked learned-segmentation provider.
`list_imaging_analysis_envs()` / `list_radiomics_envs()` now return capability states
rather than legacy venv ready markers. Upgrade deployments must explicitly prepare
and enable selected capabilities before analyst jobs; existing resources and
references continue to work in the core.
