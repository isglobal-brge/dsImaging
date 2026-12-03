#!/usr/bin/env bash
# Administrator/pod workflow. Every per-case command is bounded to 850 seconds.
# Environment: LUNGMASK_PYTHON, LCTSC_WORK, R231_WEIGHT; optional LUNGMASK_DEVICE=cpu.
set -euo pipefail
admin_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
python_bin=${LUNGMASK_PYTHON:?Set LUNGMASK_PYTHON to the prepared Python 3.11 executable}
work_dir=${LCTSC_WORK:?Set LCTSC_WORK to a persistent pod data directory}
weight=${R231_WEIGHT:?Set R231_WEIGHT to the SHA-256 verified R231 checkpoint}
device=${LUNGMASK_DEVICE:-gpu}
mkdir -p "$work_dir/samples" "$work_dir/prepared" "$work_dir/results"
gpu_flags=()
if [[ "$device" == gpu ]]; then
  gpu_flags=(--gpu)
elif [[ "$device" != cpu ]]; then
  printf '%s\n' 'LUNGMASK_DEVICE must be gpu or cpu' >&2
  exit 2
fi
timeout 850 "$python_bin" "$admin_dir/segmentation_eval_lungmask.py" bundle \
  --weight "$weight" --models "$work_dir/models"
while IFS= read -r patient; do
  timeout 850 "$python_bin" "$admin_dir/segmentation_eval_lungmask.py" fetch \
    --patient "$patient" --output "$work_dir/samples"
done < <("$python_bin" -c 'import csv,sys; print("\n".join(sorted({r["patient_id"] for r in csv.DictReader(open(sys.argv[1]))})))' "$admin_dir/lctsc-test-series.csv")
timeout 850 "$python_bin" "$admin_dir/segmentation_eval_lungmask.py" prepare \
  --samples "$work_dir/samples" --output "$work_dir/prepared"
while IFS= read -r patient; do
  for stage in runner direct; do
    timeout 850 "$python_bin" "$admin_dir/segmentation_eval_lungmask.py" validate \
      --cases "$work_dir/prepared/cases.csv" --patient "$patient" --stage "$stage" \
      --weight "$weight" --models "$work_dir/models" --output "$work_dir/results" \
      --batch-size "${LUNGMASK_BATCH_SIZE:-4}" --threads "${LUNGMASK_THREADS:-2}" "${gpu_flags[@]}"
  done
done < <("$python_bin" -c 'import csv,sys; print("\n".join(r["patient_id"] for r in csv.DictReader(open(sys.argv[1]))))' "$work_dir/prepared/cases.csv")
"$python_bin" "$admin_dir/segmentation_eval_lungmask.py" summarize --output "$work_dir/results"
# Upload image/reference/prediction collections at their original S1/S2/S3 sites,
# connect the store resources, then run inst/examples/lungmask-lctsc.R
# from dsImagingClient. All per-patient output above remains administrator-local.
