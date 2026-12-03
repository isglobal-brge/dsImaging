#!/usr/bin/env python3
"""Test supervisor. SIMULATED / NO HARDWARE CONFIDENTIALITY.

The compute subprocess gets request/output paths and approved thread controls.
It receives no broker/signing keys. Local host access is explicitly not isolated.
"""
import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def run(d, request, sources, definition, scratch):
    request = copy.deepcopy(request)
    for descriptor in request.get("inputs", {}).values():
        logical = Path(descriptor["path"]).name
        path = sources[logical]
        d.require(hashlib.sha256(Path(path).read_bytes()).hexdigest() == descriptor["sha256"],
                  "test_input_digest")
        descriptor["path"] = str(path)
    output = scratch / "output"
    output.mkdir()
    request_file = scratch / "compute-request.json"
    d.atomic_write(request_file, d.canonical(request))
    replacements = {"{request_file}": str(request_file), "{input_dir}": str(scratch / "input"),
                    "{output_dir}": str(output), "{step_dir}": str(scratch)}
    argv = [replacements.get(value, value) for value in definition["args_template"]]
    allowed = {"OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS",
               "NUMEXPR_NUM_THREADS", "ITK_GLOBAL_DEFAULT_NUMBER_OF_THREADS"}
    env = {"PATH": "/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1", "LANG": "C.UTF-8"}
    env.update({key: str(value) for key, value in (definition.get("env") or {}).items() if key in allowed})
    completed = subprocess.run([definition["command"], *argv], env=env,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               timeout=min(float(definition.get("timeout_secs", 120)), 150))
    if completed.returncode:
        sys.stderr.buffer.write(completed.stderr)
        raise RuntimeError("synthetic_compute_failed")
    request_file.unlink()
    return output


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("--module", required=True)
    args = parser.parse_args()
    sys.path.insert(0, args.module)
    import dshpc_delegation as d
    start = d.json_load(sys.stdin.buffer.readline())
    root = Path(start["directory"])
    definition = start["definition"]
    budget = d.limits(start["policy"])
    if start["mode"] == "trusted":
        private = d.read_json(root / "input" / "request.json")
        sources = {p.name: p for p in (root / "input").iterdir() if p.is_file()}
        output = run(d, private, sources, definition, root)
        receipt = d.trusted_result(d.read_json(root / "request.json"), start["controller_public"],
                                   d.private_key(start["signer_private"]), output, budget)
    else:
        session = d.SupervisorSession(d.read_json(root / "bundle" / "request.json"),
                                      start["controller_public"])
        print(json.dumps(dict(exchange_public=session.exchange_public,
                              signing_public=session.signing_public)), flush=True)
        session.receive_keys(d.json_load(sys.stdin.buffer.readline()))
        with tempfile.TemporaryDirectory(prefix="SIMULATED-PLAINTEXT-", dir=root) as temporary:
            scratch = Path(temporary)
            private = session.decrypt_inputs(root / "bundle", scratch / "input", budget["max_input_bytes"])
            d.require(private["request"]["command"] == definition["command"], "test_runtime_command")
            sources = {logical: record["path"] for logical, record in private["inputs"].items()}
            output = run(d, private["request"]["runner_request"], sources, definition, scratch)
            receipt = session.seal_result(output, root / "output", budget)
        session.keys = None
    d.atomic_write(root / "receipt.json", d.canonical(receipt))
    print(json.dumps({"receipt_ready": True}), flush=True)


if __name__ == "__main__":
    main()
