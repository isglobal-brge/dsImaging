# Imaging reference contract, version 1

`resource-file` requires R >= 4.1 and the Imports in DESCRIPTION. Opening an
imaging Resource, complete patient admission, metadata, source listing, catalog
listing and reference assignment need no Python, dsHPC, Arrow or S3 library.
CSV metadata, source-file manifests, image indexes and mask indexes are supported.
Parquet uses the optional Arrow adapter; S3 uses optional paws.storage. A missing adapter
fails closed without relaxing admission. No optional runtime is installed on demand.

An analyst invokes the allowlisted **assign** method
`imagingReferenceDS("img", "images")` (or an opaque derived asset ID). It produces
`dsimaging_reference_v1`, containing a random session capability only. The object
must remain server-side; it is not an aggregate result or a portable credential.
A reference authorizes the complete admitted collection, never a patient subset.

A trusted installed DataSHIELD server package calls
`dsImaging::imagingResolveReference("input_ref", owner_env = session_env)`.
The returned private list has `contract = "dsimaging-reference"`, `version = 1`,
`kind`, `identity`, `collection_seal`, `privacy`, `roster`, `backend`, `records`
and `asset`. Source records bind each admitted sample and patient to exact object
SHA-256, size and optional S3 version. Derived descriptors have an immutable asset
ID and derivation identity. This function is not a DataSHIELD method and rejects
direct analyst calls. Its result includes private storage information and must
never be returned by an aggregate method.

Released contract 1.x sources also include private `relations`, preserving sparse
masks, RT/SEG associations, WSI file bundles and partial derived generations.
Each group's records carry its own asset IDs and transitive `privacy_ids`; its
`roster` always describes the full admitted cohort. Trusted consumers can call
`imagingMaterializeReference()` to fetch exact versions, verify sizes/SHA-256 and
retain companion paths. Returned file records include `local_path`. It rechecks
revocation after reading and removes incomplete staging on failure. See
[collection migration](collection-migration.md) for registration and deletion.

Reinstated voxel radiomics produces `kind = "voxel_map_root"`. Its private
`asset$voxel_manifest` names source-aligned NIfTI maps, each map's support mask,
feature names, effective settings hash, source lineage and file digests.
Reference resolution verifies the complete roster and every map checksum;
the reference identity also binds that manifest. Consumers can select feature
maps for habitat clustering or models without transferring pixels to analysts.
Keep ROI measurements private and implement patient-level aggregate gates;
the built-in frozen summary protocol is documented in [voxel maps](voxel-maps.md).

The consumer verifies every staged object against its admitted size/hash, fetches
its version when supplied, then resolves the reference again before accepting the
result. It must keep execution in the approved site boundary and apply its own
patient-aware disclosure controls. The contract does not certify third-party
runner isolation or an aggregate's privacy. Reference resolution rechecks source
publication locks, collection seals and patient rosters. Destroying/replacing the
source handle or changing its manifest revokes the reference. Copying the visible
object into another session cannot reproduce its private registry entry.

Recover analyses with saved logical tracking IDs and fresh Resource authorization;
do not save session capabilities. Derivation and collection hashes remain private;
only software and effective scientific configuration fingerprints are public.
