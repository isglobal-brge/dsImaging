#!/usr/bin/env bash
# Administrator/pod only. Supply a prepared radiomics-cpu Python environment.
# Each mode is independently bounded and resumable; no full collection fetch.
set -euo pipefail
CONTROL_SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
: "${CONTROL_ROOT:?Set CONTROL_ROOT to persistent site-local evidence storage}"
RAD_PYTHON=${RAD_PYTHON:-python3}
mkdir -p "$CONTROL_ROOT"
mode=${1:?Use ibsi, rider-plan, rider-download, or rider-run}
shift
case "$mode" in
  ibsi)
    mkdir -p "$CONTROL_ROOT/ibsi-source"
    "$RAD_PYTHON" - "$CONTROL_ROOT/ibsi-source" <<'PY'
import hashlib, pathlib, sys, urllib.request
root = pathlib.Path(sys.argv[1])
base = "https://raw.githubusercontent.com/theibsi/data_sets/6da96021bc91faf4c0cb7fd7fa56a4225d2064a8/ibsi_1_digital_phantom/nifti/"
assets = {
 "phantom.nii.gz": (base + "image/phantom.nii.gz", "83773ac2a288aa93cf819a98eaf301c18d35d5876182ec9c18733184e2b7a83a"),
 "mask.nii.gz": (base + "mask/mask.nii.gz", "3032d340944b577b83bc559ea7ae9a6034b84633a840eff39570ec17aa1d6281"),
 "IBSI-1-submission-table.xlsx": ("https://ibsi.radiomics.hevs.ch/assets/IBSI-1-submission-table.xlsx", "3af20577b580f2161bd546e147338ff226abb1676488e2906f2ce908b7985710")}
for name, (url, digest) in assets.items():
    destination = root / name
    if not destination.exists():
        with urllib.request.urlopen(url, timeout=60) as response:
            data = response.read(2*1024*1024)
        if hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("Pinned source changed: " + name)
        destination.write_bytes(data)
    if hashlib.sha256(destination.read_bytes()).hexdigest() != digest:
        raise ValueError("Cached source checksum differs: " + name)
PY
    timeout 900 "$RAD_PYTHON" "$CONTROL_SCRIPT_DIR/technical_controls.py" ibsi \
      --source "$CONTROL_ROOT/ibsi-source" --output "$CONTROL_ROOT/ibsi" "$@"
    ;;
  rider-plan|rider-download)
    options=()
    if [[ -n "${RIDER_DIGEST:-}" ]]; then options+=(--digest "$RIDER_DIGEST"); fi
    if [[ "$mode" == rider-download ]]; then options+=(--download); fi
    timeout 900 "$RAD_PYTHON" "$CONTROL_SCRIPT_DIR/prepare_rider_manifest.py" \
      --output "$CONTROL_ROOT/rider-roster" "${options[@]}" "$@"
    ;;
  rider-run)
    timeout 900 "$RAD_PYTHON" "$CONTROL_SCRIPT_DIR/technical_controls.py" rider \
      --manifest "${RIDER_MANIFEST:-$CONTROL_ROOT/rider-roster/rider_manifest.csv}" \
      --output "$CONTROL_ROOT/rider" --allow-frame-uid-mismatch --worker-parity "$@"
    ;;
  *) printf 'Unknown mode: %s\n' "$mode" >&2; exit 2 ;;
esac
