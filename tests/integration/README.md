# Two-site analyst acceptance

The installed analyst script is
[`dsImagingClient/inst/examples/plug-and-play.R`](../../../dsImagingClient/inst/examples/plug-and-play.R).
It accepts a standard DSI login data frame and uses exported client APIs from
login through imaging jobs, assignments, clinical joins, logistic and Cox models,
client meta-analysis, and per-site/pooled Dice and image summaries. For DSOpal,
supply DSOpal logins and the registered resource and clinical table names.

The DSLite stand-in uses forty synthetic patients at each of two sites, with
separate clinical tables. `plug_and_play_admin.R` is the test service setup;
it installs no study contract, release ledger, custom nfilter setting or manual
runtime revision. It prepares each capability once and registers resources.
Normal site workers are replaced by synchronous service-side scheduling.

```bash
export R_LIBS_USER=/absolute/path/to/rlib
export DSIMAGING_TEST_PYTHON=/absolute/path/to/prepared/venv/bin/python
export PYTHONDONTWRITEBYTECODE=1
export ITK_GLOBAL_DEFAULT_NUMBER_OF_THREADS=2
# From the server source; use a fresh run directory.
timeout 900 Rscript tests/integration/plug_and_play_admin.R /tmp/plug-and-play
```

Install dsBase/dsBaseClient, dsSurvival/dsSurvivalClient, metafor, DSI, DSLite,
dsHPC/dsHPCClient and these two packages into that library. The prepared Python
needs NumPy, SimpleITK, PyRadiomics, PyYAML and cryptography. No additional
segmentation-distance dependency is needed. The script prints aggregates and
writes `analyst-output.json`; patient rows and images stay inside the servers.
It checks that the imaging mean and quantile conveniences exactly match dsBase.

The test explicitly selects `pai_ct_synthetic_v1`, a fixed software fixture.
Production defaults to `pai_ct_research_sitk_v1` with its pinned real bundle.
Real feature parity is a separate gate described in [../../pod/README.md](../../pod/README.md).
The existing parity tests remain unchanged by the plug-and-play work.

**The supervisor/delegation verifier is SIMULATED / NO HARDWARE CONFIDENTIALITY.**
The stand-in exercises the installed signing, completion verification and
publication paths but does not prove remote-host isolation or clinical utility.
Run directories contain private synthetic data, state and ephemeral keys;
retain aggregate evidence and remove private scratch after inspection.

Additional bounded transport and voxel tests use the same environment:

```bash
timeout 300 Rscript tests/integration/radiomics_study.R trusted /tmp/radiomics-trusted
timeout 300 Rscript tests/integration/radiomics_study.R confidential /tmp/radiomics-encrypted
timeout 180 Rscript tests/integration/tampered_completion.R trusted /tmp/tamper-trusted
timeout 180 Rscript tests/integration/tampered_completion.R confidential /tmp/tamper-encrypted
timeout 300 Rscript tests/integration/voxel_study.R trusted /tmp/voxel-trusted
timeout 300 Rscript tests/integration/voxel_study.R confidential /tmp/voxel-encrypted
```

`voxel_analyst.R` assigns per-patient ROI measurements and uses dsBase means;
raw maps remain accessible only through a private opaque reference. The voxel
controller checks private values, reauthorization, recovery and tamper rejection.
No administrator freeze step exists. Radiomics transport and tampered-completion
fixtures retain their signing/publication checks.

For numerical voxel parity set `DSIMAGING_TEST_PYTHON` and run the testthat suite.
Optionally set `DSIMAGING_TEST_VOXEL_PUBLIC` to a local directory containing the
PyRadiomics v3.0.1 `lung1_image.nrrd` and `lung1_label.nrrd` from its BSD-licensed
[data directory](https://github.com/AIM-Harvard/pyradiomics/tree/v3.0.1/data).
No test downloads data implicitly. Keep its licence and never return sample
images to the analyst. `voxel_benchmark.py` separately records synthetic resource
use and time-budget failures.
