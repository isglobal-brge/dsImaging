#!/usr/bin/env python3
"""Local integration transport. SIMULATED / NO HARDWARE CONFIDENTIALITY.

Uses the installed dsHPC protocol implementation, a separate supervisor process
and a separate transport directory. This is a test adapter, never a deployment
adapter: the host can inspect all plaintext and all test signing identities.
"""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("--module", required=True)
    parser.add_argument("--policy", required=True)
    parser.add_argument("--identities", required=True)
    parser.add_argument("--registry", required=True)
    parser.add_argument("--tamper", action="store_true")
    args = parser.parse_args()
    sys.path.insert(0, args.module)
    import dshpc_delegation as d
    import yaml

    policy = d.read_json(args.policy)
    identities = Path(args.identities)
    controller = d.public(d.private_key(identities / "controller.pem"))
    step = Path(os.environ["DSHPC_LOCAL_STEP_DIR"])
    signed = d.read_json(step / "delegation-request.json")
    context = d.verify_signed(signed, controller)["context"]
    runner_name = os.environ["DSHPC_RUNNER"]
    d.require(runner_name.replace("_", "").isalnum(), "test_runner_name")
    definition = yaml.safe_load((Path(args.registry) / (runner_name + ".yml")).read_text())
    d.require(definition["protocol"] == "request_v1", "test_request_protocol")
    with tempfile.TemporaryDirectory(prefix="dsimaging-test-transport-") as temporary:
        root = Path(temporary)
        broker = None
        if policy["mode"] == "trusted":
            shutil.copytree(step / "input", root / "input")
            d.atomic_write(root / "request.json", d.canonical(signed))
        else:
            shutil.copytree(step / ("sealed-" + context["attempt_id"]), root / "bundle")
            broker = d.Broker(policy["broker_directory"], policy)
        child = subprocess.Popen(
            [sys.executable, str(Path(__file__).with_name("signed_supervisor.py")),
             "--module", args.module], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env={"PATH": "/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1"})
        try:
            start = dict(directory=str(root), mode=policy["mode"], controller_public=controller,
                         definition=definition, policy=policy)
            # Only the trusted supervisor receives a long-lived test signer.
            # In encrypted mode it creates an ephemeral signer inside its process.
            if policy["mode"] == "trusted":
                start["signer_private"] = str(identities / "supervisor.pem")
            child.stdin.write(d.canonical(start) + b"\n")
            child.stdin.flush()
            if broker:
                keys = d.json_load(child.stdout.readline())
                quote = d.sign(dict(warning=d.SIMULATED, context=context, issued_at=int(time.time()),
                                    debug=False, image_digest=policy["image_digest"],
                                    binding=d.key_binding(context, keys["exchange_public"],
                                                          keys["signing_public"])),
                               d.private_key(identities / "authority.pem"))
                envelope = broker.release(context["attempt_id"], dict(keys, quote=quote))
                child.stdin.write(d.canonical(envelope) + b"\n")
                child.stdin.flush()
            out, err = child.communicate(timeout=180)
            if child.returncode != 0:
                # Private diagnostics are retained only in the site-local step.
                (step / "test-supervisor-error.log").write_bytes(err)
            d.require(child.returncode == 0 and d.json_load(out) == {"receipt_ready": True},
                      "test_supervisor_failed")
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate()
            if broker:
                broker.close()
        output = step / "output"
        output.mkdir(exist_ok=True)
        d.require(not list(output.iterdir()), "test_output_not_empty")
        shutil.copytree(root / "output", output, dirs_exist_ok=True)
        shutil.copyfile(root / "receipt.json", step / "delegation-result.json")
        if args.tamper:
            candidate = next(p for p in output.rglob("*") if p.is_file())
            with candidate.open("ab") as stream:
                stream.write(b"tampered-after-signature")
    print("synthetic-" + context["job_id"])


if __name__ == "__main__":
    main()
