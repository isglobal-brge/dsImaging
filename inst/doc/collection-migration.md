# Released collections in 0.7.0

The manager's whole task is to release a collection and register its Resource on
a prepared DataSHIELD profile. No study registry, roster, analysis approval or
disclosure option is required. Existing `imaging+dataset` schema-1 Resources keep
their existing registry/direct-S3 behavior during migration.

## Registration

In Opal choose **Released imaging collection** and paste the complete JSON printed
by dsimaging-admin 0.4.0. Supply S3 credentials in the form's credential fields.
For scripts:

```r
settings <- jsonlite::fromJSON("manager-settings.json", simplifyVector = FALSE)
resource <- dsImaging::imaging_collection_resource(settings,
  identity = Sys.getenv("DSIMAGING_RESOURCE_ACCESS_KEY"),
  secret = Sys.getenv("DSIMAGING_RESOURCE_SECRET_KEY")
)
opalr::opal.resource_create(opal,
  project = settings$resource$project,
  name = settings$resource$name, url = resource$url,
  identity = resource$identity, secret = resource$secret
)
```

Leave credentials empty for filesystem or a prepared node IAM chain. The helper
selects the revision's adjacent `collection.json` from older manager handoffs.
It also understands native `collection_uri`, `manifest_sha256` and `s3`/`storage`
settings. Current manager 0.4.0 settings already carry the native collection URL;
the helper also understands earlier settings documents. Filesystem paths must be readable by the compute account; the Resource
itself supplies the absolute path. A profile may optionally restrict filesystem
roots with `dsimaging.allowed_roots`.

`imaging+collection://<id>?manifest=<encoded-uri>&revision=<revision>` names an
explicit release. It never follows `current.json`. Updating a Resource admits a
new revision after a fresh initialization. Do not edit released bytes in place.
The reader checks the release receipt and manifest SHA-256 at admission and
revalidation, and fails closed on a revocation marker or a failed revocation
lookup. Missing permissions cannot masquerade as an absent marker.

Armadillo managers serialize the Resource using `inst/resources/armadillo.R`,
upload that JSON as a protected rawfile and register its rawfile URL with
`format = "dsimaging-collection:1"`. The service's scoped internal Resource JWT
retrieves the descriptor; it is discarded before storage access. The descriptor
can contain secrets and must retain Armadillo's admin-only raw-object boundary.
No marker table, registry mount or additional R option is needed. Actual platform
registration and permissions should be verified by the deployment harness.

## S3 profiles

Prepare `paws.storage >= 0.11.0` and `paws.common >= 0.9.0`. This is a pure R SDK
path; Python and Arrow are unnecessary for relational Resource admission. Older
`aws.s3` installations may coexist, but do not implement this transport. Paws
keeps signing region separate from an explicit HTTP(S) endpoint, preserves
institution hostnames, and applies AWS partition rules when the endpoint is
omitted. `addressing_style` is `path`, `virtual` or `auto` (path for explicit
custom endpoints). Use an explicit FIPS endpoint when required. TLS verifies
certificates using the compute profile's installed trust store.

Nonsecret `s3` settings may include `endpoint`, `region`, `addressing_style`,
`use_dual_stack`, `sse` (`AES256`, `aws:kms`, `aws:kms:dsse`) and `kms_key_id`.
SSE options apply to writes; encrypted reads use normal SDK authorization.
The public backend API accepts inclusive zero-based `byte_range = c(start, end)`
and exact `version_id`. Ranges do not replace whole-file integrity checks.

For temporary keys, Resource identity is the access key and secret is JSON:
`{"secret_access_key":"...","session_token":"..."}`. These fixed credentials
expire. For renewal, use a prepared SDK profile and Resource secret
`{"profile":"reader"}` with empty identity. Profiles can chain roles through
`source_profile` or `credential_source`; the SDK obtains temporary credentials.
Empty credentials use the node SDK chain. Never put secrets in a URI, registry,
manifest, analyst script or worker YAML. Worker execution stages verified input
copies at the site; the authorizing Resource stays in its R session.
Legacy per-image generation state likewise stores only the collection locator
and seal. Additional S3 batches use an admitted Resource in the active session;
after disconnecting, reopen that release before recovering pending work. No
credential file or worker credential option is needed for these Resources.

The generic optional change listener now uses `dsimagingstore.s3_endpoint`,
`s3_access_key`, `s3_secret_key`, `s3_buckets` and `s3_webhook_port` under the same
option prefix (or uppercase `DSIMAGINGSTORE_S3_*` environment names). Events only
invalidate hints. ETags are never content hashes. Released collections do not
require a listener. The SDK's `request_checksum_calculation="when_required"`
avoids an optional CRC compatibility issue while retaining SigV4 SHA-256 signing
and explicit application SHA-256 verification.

## Relations and disclosure

The private reference contains the full cases/series/assets graph, exact file
locators, geometry, provenance and generation input pins. Groups include images,
masks, RT structures, segments, slides and derived tables; unknown kinds remain
available as `kind_<normalized-kind>`. Sparse groups keep the admitted patient
roster. `imagingMaterializeReference()` is a trusted-server API that preserves
bundle companion paths, checks every byte digest/size/version and revalidates
the release after reading. It is absent from the DataSHIELD method allowlist.

Current per-patient CSV/Parquet derived tables can be assigned through the normal
load API. Missing samples become `NA` rows in the full cohort. Repeated scans use
the existing explicit patient aggregation rule. Stale generations are retained
for provenance but refused as current inputs. Early 1.0 raw RT/SEG references
without generation pins remain readable; computed derived generations require
their pins. Scientific runner requirements still apply to the selected inputs;
generic reference support does not certify every RT/WSI conversion capability.

Analysts use exported dsImagingClient functions over DSI, then `ds.merge` and
`ds.glm`. See `dsImagingClient/inst/examples/store-collection.R`. Patient rows and
pixels stay at the site; dsBase applies its normal gates. Three patients cannot
fit even an intercept with the default `nfilter.glm=0.33`. Test that refusal and
use a separate synthetic cohort for a successful model; do not lower the gate.

Revocation prevents subsequent admission, reference resolution and publication.
It does not erase data already in worker memory or assigned patient tables.
The site's deletion coordinator must drain active work and remove derived caches,
session state and backups. Automatic store cache registration/writeback is outside
this reader change; store erasure receipts must keep compute coordination pending.

## Validation

Run `tools/test-server.R` with the prepared Python on `PATH`, and provide a private
JSON S3 configuration via `DSIMAGING_S3_TEST_CONFIG` for `test-s3-live.R`. The
suite exercises actual signed requests against a generic service and synthetic
AWS HTTP responses, including chained STS roles, partition/host rules, encryption
headers, versioned and range reads. It does not claim live AWS IAM/KMS qualification.
`tools/test-resource-form.js` checks the form transformation with Node.
