#!/usr/bin/env bash
# Administrator pod commands. Each invocation is bounded; schedule case steps
# as job arrays. See segmentation_eval_totalseg_v1.md for the full sequence.
set -euo pipefail
DSIMAGING_INST="${DSIMAGING_INST:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
POD_WORK="${POD_WORK:?Set POD_WORK to a persistent pod directory (at least 200 GB free)}"
PYTHON_BASE="${PYTHON_BASE:-python3.11}"
VARIANT="${VARIANT:-cuda124}"
RSCRIPT="${RSCRIPT:-Rscript}"
export DSIMAGING_MODELS="${DSIMAGING_MODELS:-$POD_WORK/models}"
export PYTHONDONTWRITEBYTECODE=1
PYTHON="$POD_WORK/venv/bin/python"
ADMIN="$DSIMAGING_INST/admin/segmentation_eval_totalseg_v1.py"
mkdir -p "$POD_WORK"
case "${1:-}" in
  prefetch)
    timeout 850 "$PYTHON_BASE" "$ADMIN" prefetch --variant "$VARIANT" --output "$POD_WORK/wheelhouse"
    ;;
  software-build)
    test -x "$PYTHON" || timeout 30 "$PYTHON_BASE" -m venv "$POD_WORK/venv"
    timeout 850 "$PYTHON" -m pip install --no-index --find-links "$POD_WORK/wheelhouse" --require-hashes --no-build-isolation -r "$DSIMAGING_INST/capabilities/locks/build.txt"
    ;;
  software)
    timeout 850 "$PYTHON" -m pip install --no-index --find-links "$POD_WORK/wheelhouse" --require-hashes --no-build-isolation -r "$DSIMAGING_INST/capabilities/locks/segmentation-totalseg-v1-$VARIANT.txt"
    timeout 30 "$PYTHON" -m pip check
    ;;
  weights)
    timeout 850 "$PYTHON_BASE" "$ADMIN" bundle --models "$DSIMAGING_MODELS"
    ;;
  capability)
    export TOTALSEG_V1_PYTHON="$PYTHON" TOTALSEG_V1_VARIANT="v1-$VARIANT"
    export DSIMAGING_ANALYSIS_HOME="${DSIMAGING_ANALYSIS_HOME:-$POD_WORK/site-analysis}"
    export DSHPC_HOME="${DSHPC_HOME:-$POD_WORK/site-hpc}" DSHPC_DISABLE_AUTOSTART=1
    timeout 850 "$RSCRIPT" - <<'RSCRIPT'
options(dshpc.home=Sys.getenv("DSHPC_HOME"), dshpc.worker_autostart=FALSE,
        dsimaging.analysis.home=Sys.getenv("DSIMAGING_ANALYSIS_HOME"),
        dsimaging.analysis.models_dir=Sys.getenv("DSIMAGING_MODELS"))
suppressPackageStartupMessages(library(dsHPC))
stopifnot(dir.exists(file.path(Sys.getenv("DSHPC_HOME"), "runners")))
dsImaging::prepare("segmentation-totalseg-v1",
  python=Sys.getenv("TOTALSEG_V1_PYTHON"), variant=Sys.getenv("TOTALSEG_V1_VARIANT"),
  model=list(provider="totalsegmentator_v1",task="total"), enable=TRUE)
RSCRIPT
    ;;
  download-amos)
    # Resumable 24.234-GB official archive. Reinvoke after a timeout; no partial
    # archive is accepted by extract-amos until the published size/MD5 match.
    timeout 800 curl --fail --location --retry 3 --continue-at - --output "$POD_WORK/amos22.zip" 'https://zenodo.org/records/7262581/files/amos22.zip?download=1'
    timeout 60 curl --fail --location --output "$POD_WORK/amos-meta.csv" 'https://zenodo.org/records/7262581/files/labeled_data_meta_0000_0599.csv?download=1'
    printf '%s  %s\n' 524fdc33d32ca06b37ae4b5ff4ddf5f4 "$POD_WORK/amos-meta.csv" | md5sum --check
    ;;
  extract-amos)
    timeout 850 "$PYTHON_BASE" "$ADMIN" extract_amos --archive "$POD_WORK/amos22.zip" --output "$POD_WORK/amos"
    ;;
  download-pediatric-one)
    timeout 850 "$PYTHON_BASE" "$ADMIN" download_pediatric --index "${2:?Index 0..358}" --output "$POD_WORK/pediatric-archives"
    ;;
  index)
    timeout 850 "$PYTHON_BASE" "$ADMIN" cohort_index --amos "$POD_WORK/amos" --amos-meta "$POD_WORK/amos-meta.csv" --pediatric "$POD_WORK/pediatric-archives" --prepared "$POD_WORK/prepared" --output "$POD_WORK/cases.csv"
    ;;
  prepare-one)
    timeout 850 "$PYTHON" "$ADMIN" prepare_index --cases "$POD_WORK/cases.csv" --index "${2:?Index 0..658}"
    ;;
  predict-one)
    timeout 890 "$PYTHON" "$ADMIN" predict --cases "$POD_WORK/cases.csv" --index "${2:?Index 0..658}" --models "$DSIMAGING_MODELS" --output "$POD_WORK/results" --device "${DEVICE:-gpu}" --timeout 850
    ;;
  *)
    printf '%s\n' 'Steps: prefetch, software-build, software, weights, capability, download-amos, extract-amos, download-pediatric-one INDEX, index, prepare-one INDEX, predict-one INDEX' >&2
    exit 2
    ;;
esac
