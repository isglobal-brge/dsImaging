# One source release, optional platform flavours

These are build recipes, not published or certified image tags. No image was built
in the 0.7.0 development job: this host has no container engine and the CUDA lock
alone contains over 3 GB of compressed artifacts. Do not infer platform or GPU
validation from a recipe. The development report records measured R installs and
existing Python inventory separately.

These platform images run their installed Python as a host runtime inside the
platform process boundary. They are distinct from standalone dsHPC runner
containers: the latter remain unready with `container_execution_unvalidated`
until the adapter supplies a validated input/profile/staging/model mount contract.

Both Opal Rock and Armadillo use `Dockerfile` and the same exported `release.json`.
Every source archive is generated from a full commit and verified by SHA-256.
Choose digest-pinned platform base images that already contain the selected R
closure (including core Imports). No recipe installs from mutable CRAN, GitHub
branches, apt, or unpinned pip requirements. Base images and the final images
must be recorded by digest in the deployment inventory; no invented digest is
provided here.

From the final committed 0.7.0 server checkout, export the reviewable context:

```sh
python3 tools/export-release.py \
  --server-revision "$(git rev-parse dev/0.7.0^{commit})" \
  --client-repo ../dsImagingClient \
  --client-revision "$(git -C ../dsImagingClient rev-parse dev/0.7.0^{commit})" \
  --rock-base "$APPROVED_ROCK_IMAGE_AT_SHA256" \
  --armadillo-base "$APPROVED_ARMADILLO_IMAGE_AT_SHA256" \
  --output /srv/build/dsimaging-0.7.0
```

The exporter resolves and records the commit IDs immediately; the resulting lock
contains no branch names. It refuses versions other than 0.7.0. The final job
report also records the exact commits suitable for an Opal `ref` installation.
For an Opal installation use that complete server commit as `ref`, choose the
intended cluster/profile, and publish its approved DataSHIELD methods separately.
For Armadillo build the selected flavour, record its resulting image digest,
select that digest as the analysis profile, and whitelist the intended methods.
Review the effective method lists after every upgrade, including retired aliases.

| Flavour | Optional installed components | Runtime preparation |
| --- | --- | --- |
| `resource-file` | Core R dependencies | None; file/CSV admission and references |
| `resource-s3-parquet` | `paws.storage >= 0.11.0`, `paws.common >= 0.9.0`, `arrow` | None; storage and codec only |
| `radiomics-cpu` | `dsHPC`, `arrow`, `processx`; hash-locked PyRadiomics | CPU smoke at build, disabled until site enables |
| `segmentation-gpu` | `dsHPC`, `arrow`, `processx`; MONAI and explicit CUDA 12.4 Torch closure | Build locked venv; validate GPU/model on deployed host |

For compute flavours, explicitly prefetch the selected lock plus build lock into
`wheelhouse/` using `tools/fetch-capability-artifacts.py`. Its default is a dry run;
`--download` opts in and `--max-bytes` sets a hard retained-byte budget. An existing
artifact with the wrong hash is an error. PyRadiomics and docopt use pinned source
archives; the base requires a C toolchain and CPython headers. `--no-build-isolation`
and the separate exact build lock prevent implicit build dependency resolution.

Build each desired platform/flavour with the exact base from the exported lock:

```sh
docker build /srv/build/dsimaging-0.7.0 \
  --build-arg PLATFORM=rock --build-arg FLAVOUR=resource-file \
  --build-arg PLATFORM_BASE="$APPROVED_ROCK_IMAGE_AT_SHA256" \
  --build-arg SERVICE_USER="$APPROVED_PLATFORM_SERVICE_USER"
```

Repeat with `PLATFORM=armadillo` and its locked base, changing only `FLAVOUR` as
needed. Record `docker image inspect`'s immutable output digest after publication
in your controlled registry. Run as the platform service user, make capability
receipts/runtime read-only to that user, and provide separate writable state and
credential locations. The recipe requires the approved non-root service account explicitly and restores
it after build operations. Runtime environments are installed read-only to that
account; prepare writes receipts in the separate service-owned state directory.

For radiomics, run prepare with the installed
`/opt/dsimaging-runtime/venvs/radiomics-cpu/bin/python`, the site state directory,
and `enable=TRUE` after method review. On the GPU host, expose an approved
CUDA-compatible NVIDIA driver/device, then
run `prepare('segmentation-gpu', python='/opt/dsimaging-runtime/venvs/segmentation-gpu/bin/python',
model=list(provider='monai', task='approved_bundle'), enable=TRUE)` as the designated
runtime administrator. The model must already be registered from a pinned recipe
unless `provision_model=TRUE` is explicitly supplied. Installation without this
step never advertises a usable model or GPU. Keep old runtime/image/model versions
available until their sealed jobs finish; roll back the catalog consistently with
artifact storage, not by replacing a container alone.
