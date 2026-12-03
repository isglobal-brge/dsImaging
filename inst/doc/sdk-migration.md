# Migrating unreleased dsImaging 0.7.0 to dsHPC 0.5.0

The 0.7.0 analyst radiomics API is unchanged. Install dsImaging and
dsImagingClient 0.7.0 with dsHPC/dsHPCClient 0.5.0 for execution and observation.
File/CSV resource-only use still does not require the compute packages. New
foundation-model and evaluation helpers are additive; neither accepts arbitrary
runner commands, paths, credentials, rows or statistical formulas from analysts.

## Operator upgrade

1. Drain jobs using the old runtime. Preserve their installed scripts, model
   bundles, registry, imaging catalog and dsHPC database until they finish. Back
   up consistent catalog/artifact/database state before an upgrade.
2. Deploy immutable package refs and an operator-pinned dsHPC runtime revision.
   Configure the supervised worker with its own `DSHPC_CONFIG_FILE`; session
   options cannot configure a separately running worker. Autostart remains off
   by default. See the installed dsHPC `SDK.md` and deployment instructions.
3. Archive the old unowned imaging runner YAML definitions after draining jobs,
   then remove those definitions from the active runner registry. `prepare()`
   registers owned request-v1 definitions using `register_dshpc_runner()`. A
   changed unowned definition fails closed; the package does not take ownership
   of or overwrite another package's runner. Re-run capability preparation after
   changing scripts, dependency locks, model files or runtime revisions.
4. External execution needs an administrator delegation policy and pinned
   supervisor signer. Status text alone cannot publish an output. dsHPC verifies
   the signed attempt, request/runtime binding, inventory and content before
   dsImaging's scientific validator runs. Encrypted delegation additionally needs
   an approved attestation verifier/broker. The integration scripts' simulated
   verifier is **SIMULATED / NO HARDWARE CONFIDENTIALITY** and is refused in
   production. The fixture establishes protocol integration, not host isolation.
5. Refresh the effective Opal/Rock or Armadillo method allowlists from
   `DESCRIPTION`. New assign method: `imagingProcessFoundationModelDS`. New
   aggregate method: `imagingEvaluateDS`. Administrator registration and runtime
   preparation functions must never become remote DataSHIELD methods.
6. Reauthorize Resources after reconnecting. Tracking IDs and output aliases are
   locators, not bearer authorization. Recompute old unsealed/unsnapshotted jobs;
   immutable fingerprints do not authorize a new study or cross-patient cache.

The SDK adapter submits decoded server-built specifications with `ds_job()`,
typed steps and `ds_submit()`. Inputs are copied only after admission and content
checks. Static installed scripts read request-v1 JSON instead of inherited
`DSHPC_CFG_*` environment values. Dynamic outputs use an explicitly declared
archive and inventory: domain validators check confinement, every file's hash,
complete patient membership and scientific provenance before publication.
Raw outputs and `server_reusable` references are never implicitly client-safe.

Publication uses separate v2 validators and the SDK publication key for
idempotency. The current dsHPC v2 API attaches one domain reference per tracking
root. Chained segmentation/extraction therefore retains its intermediate masks
as private pipeline artifacts and publishes the final feature asset; it no longer
adds a separately catalogued intermediate-mask cache entry. Per-image collection
publications share a private generation reference before complete-cohort
publication. This preserves final analyst results and the privacy boundary.
Keep site retention rules for private `sdk-inputs`, `sdk-publications`, foundation
context maps and accepted artifacts; these directories contain patient data.

## Foundation model

Install the `fmcib/pai-ct-v1` bundle through the existing administrator model
recipe mechanism. The bundled source recipe records both artifacts' source,
licence, exact size and SHA-256. Encoder: 738,451,713 bytes,
`8cc92ec452d1099a6de6bbfdb9e124c79d750e513a86ce6be6d91d187aca4bc2`.
Head: 81,638 bytes,
`cc9302aee752c2ebe8289e1456da49dc258fb26ef8d2ec2645b05889f29e4da9`.
The Zenodo encoder is CC BY 4.0; a separate redistribution licence for the
Dropbox head was not found. The recipe is metadata, not permission to redistribute
the weights. Provision permitted artifacts at the site; no model is downloaded
during inference or package installation.

The server default `pai_ct_research_sitk_v1` reproduces the released features
using native-grid SimpleITK float32 linear resampling, an LPS seed crop, patch
orientation, raw-HU padding and `(HU+1024)/3072` normalization. Upgrade dsImagingClient alongside the server: older clients reject the new
profile identifier. Re-prepare the
capability with the updated lock (adds SimpleITK 2.2.1); drain old jobs before
upgrading. Existing `pai_ct_historical_a21` and `pai_ct_current_1f1c0c8` profile
hashes and behavior remain unchanged for replay, but neither matches the
released tables. The new profile changes derivation identity: rerun old feature
extractions and never pool profiles. See `foundation-model.md` and the pod gate.
Full-volume resampling
stays at the site so pre-cropping cannot alter its grid. Only final header-free
patches and job pseudonyms are delegated; identifiers, physical coordinates and
inverse mappings remain local. The frozen head returns death risk as one minus
class-1 survival probability. Feature order is `feature_0001` through
`feature_4096`; scores and embeddings remain server assets.

dsHPC 0.5.0 currently reloads optional numeric crop declarations as JSON lists,
which its dispatch validator rejects. This adapter omits that optional declaration
and uses `minimised=TRUE`; the actual 50-cubed tensor, dimensions, profile and
content hashes remain mandatory and validated. No full CT is substituted.

`pai_ct_synthetic_v1` and the `synthetic` capability variant are explicit test
fixtures. They do not establish clinical fidelity. Follow `pod/README.md` to
compare the real encoder/head against the authors' released per-case references
before using the historical profile for replication. Pin the full runtime as
well as the transform and checkpoint. The original IDC analysis is tag
`v.2.1.0`, commit `981035d8568640f4a58879762cb2fa6d9f4185d1`.

## Evaluation

Use the administrator-only `imaging_evaluation_register()` to bind one complete
patient roster, frozen score asset, outcomes, cutpoint and time grid. Its durable
ledger forbids changes and overlapping registrations, including under another
dataset ID. It is intentionally conservative: alternative eligibility rules or
score sensitivities need a separately reviewed protocol-family design, not a
ledger reset. The notebook-compatible `pai_730d` option excludes early-censored
cases for both binary and time-to-event metrics. Retaining them is a different
estimand and must not be presented as the same replication.

See `EVALUATION.md` for exact definitions, ties, thresholds and disclosure
arguments. Client meta-analysis combines site estimates; it does not reconstruct
cross-site AUC/C pairs or a pooled Cox likelihood. The two-institution RADIO
meta-analysis is consequently distinct from the paper's combined-cohort result.
