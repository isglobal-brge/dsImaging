# Two-site SDK and foundation-model acceptance

These fixtures use synthetic images and outcomes. **The supervisor and encrypted
delegation verifier are SIMULATED / NO HARDWARE CONFIDENTIALITY.** They exercise
the installed dsHPC signing, encryption, attestation-envelope, key-release,
completion verification and publication protocols. They do not establish remote
host isolation or hardware attestation. No real model weights or Torch are needed.

## Administrator setup and test controller

Install dsHPC/dsHPCClient 0.5.0 and these dsImaging/dsImagingClient 0.7.0 sources
in one R library. Select an existing Python with NumPy, SimpleITK, PyRadiomics,
PyYAML and cryptography for the radiomics and signed-transport fixture:

```bash
export R_LIBS_USER=/absolute/path/to/rlib
export DSIMAGING_TEST_PYTHON=/absolute/path/to/prepared/venv/bin/python
export PYTHONDONTWRITEBYTECODE=1
export ITK_GLOBAL_DEFAULT_NUMBER_OF_THREADS=2
# From the dsImaging source root; every run directory must be fresh.
timeout 300 Rscript tests/integration/radiomics_study.R trusted /tmp/radiomics-trusted
timeout 300 Rscript tests/integration/radiomics_study.R confidential /tmp/radiomics-encrypted
timeout 300 Rscript tests/integration/foundation_study.R trusted /tmp/foundation-trusted
timeout 300 Rscript tests/integration/foundation_study.R confidential /tmp/foundation-encrypted
timeout 180 Rscript tests/integration/tampered_completion.R trusted /tmp/tamper-trusted
timeout 180 Rscript tests/integration/tampered_completion.R confidential /tmp/tamper-encrypted
timeout 300 Rscript tests/integration/voxel_study.R trusted /tmp/voxel-trusted
timeout 300 Rscript tests/integration/voxel_study.R confidential /tmp/voxel-encrypted
```

The controller scripts are administrator/test infrastructure, not analyst
API examples. `helpers.R` configures two independent DSLite stores, resource
admission, preparation receipts, runner registries, ephemeral signing identities
and dsHPC workers. `make_fixture.py` creates four radiomics cases or forty CT/seed
stand-ins per site. The local test supervisor executes computation in a separate
process; the controller ticks worker dispatch/reaping synchronously so tests are
bounded and leave no daemon behind. For encrypted mode, the supervisor receives
an encrypted input bundle, the simulated authority signs the measured identity,
and the broker checks it before releasing keys. The compute subprocess does not
receive the signing keys or imaging registry credentials.

The foundation controller privately registers the approved outcome protocol
after the risk asset is published. It verifies AUC against an independent
pairwise calculation, rejects changed outcomes/protocol aliases, checks resource
reauthorization on reconnect, and checks that public evidence contains no case
identifiers, feature rows, source paths or seed coordinates. Both score and group
Cox HR, AUC, Harrell C and coarse fixed-grid KM must be unsuppressed before all
four supported metrics are meta-analysed. The radiomics controller privately
checks assigned features and tests recovery through the existing study API.

The tamper tests change a signed output after completion and require **zero
accepted completions and zero published assets**. Every successful controller
writes `evidence.json`; retain it and the invocation log. Site data, features,
keys and protocol state inside a run directory are private test artifacts, not
analyst results. Remove the entire synthetic run directory when no longer needed.

## Analyst acceptance, after login

`analyst_workflows.R` is the separate analyst script used by the controllers. It
contains only exported client APIs, no server implementation calls, storage
paths or administrator keys. With already connected `conns`, load that script
and run:

```r
radiomics <- radiomics_submit(conns)
radiomics$run$status() # Repeat until published; normal site workers run it.
result <- radiomics_complete(conns, radiomics$run)

foundation <- foundation_submit(conns)
foundation_status(conns, foundation) # Repeat until published.
# After the administrator registers the frozen synthetic_validation protocol:
evaluation <- foundation_evaluate(conns)
evaluation$meta_analysis
```

The stand-in is explicitly selected with `pai_ct_synthetic_v1`. Production
`ds.imaging.foundation_model(conns, profile="pai_ct_research_sitk_v1")`
selects the released-feature pipeline and requires the real pinned bundle/runtime.
Upgrade dsImagingClient alongside the server to admit this profile. Real feature parity is a separate pod
gate described in [../../pod/README.md](../../pod/README.md).

`voxel_analyst.R` is the voxel-map analyst script: run `voxel_submit(conns)`,
poll the returned run, then `voxel_complete(conns, run)` and
`voxel_summary(conns)` after the administrator freezes `voxel_roi`. It uses only
exported client APIs, tests that maps cannot be assigned as tables, and assigns
an opaque reference for downstream server consumers. `voxel_study.R` separately
prepares both sites, verifies private maps and signed acceptance, registers a
small synthetic disclosure protocol, and checks recovery and no path/voxel leak.
The small fixture deliberately sets the administrator minimum to 3; production
defaults to 10 patients and always respects the current DataSHIELD floors.

For numerical acceptance, set `DSIMAGING_TEST_PYTHON` and run the voxel testthat
file. Optionally set `DSIMAGING_TEST_VOXEL_PUBLIC` to the administrator directory
containing the official PyRadiomics v3.0.1 `lung1_image.nrrd` and `lung1_label.nrrd`.
No test downloads data implicitly. Source: the project's `data/` directory,
https://github.com/AIM-Harvard/pyradiomics/tree/v3.0.1/data (BSD-3-Clause repository).
Keep the repository licence with a locally downloaded copy; do not put that
patient-level sample into analyst results. The separate bounded
`voxel_benchmark.py --python-dir inst/python --output sizing.json` measures
synthetic CT resource use and records time-budget failures explicitly.
