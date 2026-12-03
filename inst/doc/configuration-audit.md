# Configuration and registry audit (3 December 2026)

All entries below are installation/capability or security settings. None register
studies, outcomes, analyses, patient rosters or release budgets. Ordinary analysts
only need their DataSHIELD login and public resource/asset names.

Core reads `dsimaging.<name>`, then `default.dsimaging.<name>`; analysis keys
also accept the core alias. Their documented `DSIMAGING_*` environment aliases
support separate worker processes. dsHPC and optional object-store integration
have the equivalent `DSHPC_*` and `DSIMAGINGSTORE_*` fallbacks. Defaults are in the
linked source sites. No imaging nfilter or privacy-profile key is read.

`prepare()` enables successful validations by default. The prepared capability
receipt replaces any need for an administrator to set a manual imaging runtime
revision. An optional dsHPC operator revision still applies where configured.
The installation must provide writable state directories and its actual compute
backend; that is deployment configuration, never a study-registration step.

## Retained registries and allowlists

| State / allowlist | Why it remains |
| --- | --- |
| Resource registry / platform permissions | Resolves registered image resources and prevents unauthorized storage access. |
| SQLite asset catalog and generation/job state | Tracks immutable image-derived assets, aliases, retries and publication integrity. No analysis ledger. |
| Prepared capability receipts and pinned model recipes | Installation-time verification of executable, packages, model weights and supported input types. |
| Scientific profile files / optional label vocabulary / schema | Built-in defaults and analyst overrides; optional installed profiles and label enumerations describe scientific/resource schema, not release authorization. No label vocabulary registration is required. |
| Session handles / opaque image references | Keep paths, credentials and bytes outside the aggregate interface and bind authority to a login session. |
| Optional dsFlower feature-view/export state | Same-session trusted-consumer provenance; does not restrict ordinary dsBase tables, joins, or statistics. |
| DESCRIPTION ASSIGN/AGGREGATE methods | Standard Opal/DataSHIELD method exposure; distinguishes private assignment from release. |
| Runner/provider/config-field and file-type allowlists | Prevent arbitrary code, paths, credentials or unsupported file types from entering execution. |
| dsHPC runners/publishers/units and delegation policy | Scheduler and trusted execution installation, package ownership and signed publication. |
| Object-store content-hash index | Optional source-integrity caching and notifications; contains no statistical queries. |

Retired evaluation and voxel-summary tables are deleted on catalog upgrade.
No code creates a roster-overlap ledger, per-dataset contract, dominance policy,
or a separate dsImaging privacy profile.

The `profile` argument on legacy `safe_metadata_*` helpers is ignored, retained
only for source compatibility. Statistical thresholds are standard `nfilter.*`.

## dsImaging options (45 static keys)

| Key | Justification | Source |
| --- | --- | --- |
| `dshpc.admin_key` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `analysis_orchestrator.R:766` |
| `dshpc.home` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `compute_adapter.R:5` |
| `dshpc.max_jobs_global` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `analysis_orchestrator.R:1628`, `analysis_orchestrator.R:1629` |
| `dsimaging.analysis.batch_size` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `analysis_publish_hooks.R:621` |
| `dsimaging.analysis.claim_timeout_secs` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `asset_db.R:1101`, `asset_db.R:1102` |
| `dsimaging.analysis.container_image` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `analysis_runners.R:217` |
| `dsimaging.analysis.container_images` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `analysis_runners.R:208` |
| `dsimaging.analysis.home` | Storage installation: paths, authorized Resource registry or staging; defaults are supplied. | `analysis_options.R:46`, `analysis_orchestrator.R:2186`, `analysis_profiles.R:39`, `analysis_profiles.R:54` |
| `dsimaging.analysis.max_inflight` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `analysis_orchestrator.R:1627` |
| `dsimaging.analysis.model_python` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `analysis_install_models.R:18` |
| `dsimaging.analysis.model_registry` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `analysis_model_registry.R:6` |
| `dsimaging.analysis.model_sources` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `analysis_install_models.R:12` |
| `dsimaging.analysis.models_dir` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `analysis_install_models.R:6` |
| `dsimaging.analysis.venv_root` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `analysis_runners.R:84`, `capability_admin.R:140` |
| `dsimaging.asset_db` | Storage installation: paths, authorized Resource registry or staging; defaults are supplied. | `asset_db.R:67` |
| `dsimaging.claim_timeout_secs` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `asset_db.R:1103`, `asset_db.R:1104` |
| `dsimaging.credentials` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `backend_s3.R:160` |
| `dsimaging.credentials_path` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `analysis_options.R:53` |
| `dsimaging.data_dir` | Storage installation: paths, authorized Resource registry or staging; defaults are supplied. | `analysis_options.R:47`, `analysis_options.R:54`, `asset_db.R:76` |
| `dsimaging.python` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `python_runtime.R:4` |
| `dsimaging.registry_backend` | Storage installation: paths, authorized Resource registry or staging; defaults are supplied. | `privacy_contract.R:532`, `privacy_contract.R:533`, `registry.R:11`, `registry.R:12`, `registry.R:63`, `registry.R:64` |
| `dsimaging.registry_path` | Storage installation: paths, authorized Resource registry or staging; defaults are supplied. | `asset_db.R:71`, `privacy_contract.R:529`, `privacy_contract.R:530`, `registry.R:14`, `registry.R:15`, `registry.R:60`, `registry.R:61` |
| `dsimaging.registry_uri` | Storage installation: paths, authorized Resource registry or staging; defaults are supplied. | `registry.R:13` |
| `dsimaging.s3_credentials_ref` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `registry.R:21` |
| `dsimaging.s3_endpoint` | Storage installation: paths, authorized Resource registry or staging; defaults are supplied. | `registry.R:20` |
| `dsimaging.staging_dir` | Storage installation: paths, authorized Resource registry or staging; defaults are supplied. | `analysis_orchestrator.R:2185` |
| `dsimaging.voxel.limits` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `voxel_maps.R:30` |
| `dsimaging.worker_context_dir` | Storage installation: paths, authorized Resource registry or staging; defaults are supplied. | `privacy_contract.R:151` |
| `dsimaging.worker_credentials_ref` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `analysis_orchestrator.R:1749` |
| `dsimagingstore.minio_access_key` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `contentHashDS.R:35` |
| `dsimagingstore.minio_buckets` | Optional storage installation: object-store indexing / notifications; unused by ordinary file Resources. | `contentHashDS.R:24` |
| `dsimagingstore.minio_endpoint` | Optional storage installation: object-store indexing / notifications; unused by ordinary file Resources. | `contentHashDS.R:34` |
| `dsimagingstore.minio_secret_key` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `contentHashDS.R:36` |
| `dsimagingstore.minio_webhook_port` | Optional storage installation: object-store indexing / notifications; unused by ordinary file Resources. | `contentHashDS.R:39` |
| `dsimagingstore.notify_mode` | Optional storage installation: object-store indexing / notifications; unused by ordinary file Resources. | `contentHashDS.R:30` |
| `dsimagingstore.object_head` | Optional storage installation: object-store indexing / notifications; unused by ordinary file Resources. | `contentHashDS.R:201` |
| `dsimagingstore.object_lister` | Optional storage installation: object-store indexing / notifications; unused by ordinary file Resources. | `contentHashDS.R:420` |
| `dsimagingstore.object_reader` | Optional storage installation: object-store indexing / notifications; unused by ordinary file Resources. | `contentHashDS.R:234` |
| `dsimagingstore.poll_interval_secs` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `contentHashDS.R:42` |
| `dsimagingstore.resource_mapper` | Optional storage installation: object-store indexing / notifications; unused by ordinary file Resources. | `contentHashDS.R:285` |
| `nfilter.levels.density` | Standard dsBase disclosure setting; shared defaults, no imaging override. | `disclosure.R:71`, `disclosure.R:72` |
| `nfilter.levels.max` | Standard dsBase disclosure setting; shared defaults, no imaging override. | `disclosure.R:69`, `disclosure.R:70` |
| `nfilter.string` | Standard dsBase disclosure setting; shared defaults, no imaging override. | `disclosure.R:87`, `disclosure.R:88` |
| `nfilter.subset` | Standard dsBase disclosure setting; shared defaults, no imaging override. | `disclosure.R:96` |
| `nfilter.tab` | Standard dsBase disclosure setting; shared defaults, no imaging override. | `disclosure.R:101` |

## dsImagingClient options (1 static keys)

| Key | Justification | Source |
| --- | --- | --- |
| `dsimagingclient.content_hash_resolver` | Storage installation: paths, authorized Resource registry or staging; defaults are supplied. | `content_hash.R:9` |

## dsHPC options (97 static keys)

| Key | Justification | Source |
| --- | --- | --- |
| `dshpc.admin_auth_limit` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `admin_auth.R:47` |
| `dshpc.admin_key` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `admin_auth.R:38` |
| `dshpc.admin_key_file` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `admin_auth.R:2` |
| `dshpc.backend_capabilities_cmd` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:101` |
| `dshpc.backend_capabilities_ttl_secs` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:103` |
| `dshpc.backend_command_timeout_secs` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `process.R:5`, `quotas.R:26` |
| `dshpc.backend_gpu_count` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:97` |
| `dshpc.backend_max_output_bytes` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `process.R:7`, `quotas.R:28` |
| `dshpc.backend_path_mappings` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:116` |
| `dshpc.backend_pull_timeout_secs` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:27` |
| `dshpc.backend_request_optional_gpus` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:99` |
| `dshpc.cell_id` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:52` |
| `dshpc.config_file` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `config.R:5` |
| `dshpc.container_extra_args` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `quotas.R:111` |
| `dshpc.container_network` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `quotas.R:109` |
| `dshpc.container_pull` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `quotas.R:107` |
| `dshpc.container_run_as_current_user` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `quotas.R:112` |
| `dshpc.container_runtime` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `quotas.R:105` |
| `dshpc.cpu_slots` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:57` |
| `dshpc.default_runner_cpu_slots` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:64` |
| `dshpc.default_runner_memory_mb` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:63` |
| `dshpc.default_timeout_secs` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:39` |
| `dshpc.delegation_policy_file` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `delegation.R:35` |
| `dshpc.delegation_python` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `delegation.R:66` |
| `dshpc.executor_backend` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:46` |
| `dshpc.external_cancel_cmd` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:115` |
| `dshpc.external_enforce_local_resources` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:50` |
| `dshpc.external_enforce_runner_concurrency` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `quotas.R:51` |
| `dshpc.external_status_cmd` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:114` |
| `dshpc.external_submit_cmd` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:113` |
| `dshpc.fallback_node_memory_mb` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `scheduler.R:92` |
| `dshpc.gpu_count` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:58` |
| `dshpc.gpu_memory_reserve_mb` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:59` |
| `dshpc.home` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `zzz.R:19`, `zzz.R:91` |
| `dshpc.job_expiry_hours` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:42` |
| `dshpc.kubernetes_backoff_limit` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:92` |
| `dshpc.kubernetes_context` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:78` |
| `dshpc.kubernetes_image` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:84` |
| `dshpc.kubernetes_image_pull_policy` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:86` |
| `dshpc.kubernetes_kubectl` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:76` |
| `dshpc.kubernetes_mount_path` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:90` |
| `dshpc.kubernetes_namespace` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:80` |
| `dshpc.kubernetes_network_policy_enforced` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `quotas.R:30` |
| `dshpc.kubernetes_pvc` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:88` |
| `dshpc.kubernetes_run_as_group` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `quotas.R:32` |
| `dshpc.kubernetes_run_as_user` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `quotas.R:31` |
| `dshpc.kubernetes_service_account` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:82` |
| `dshpc.kubernetes_ttl_seconds_after_finished` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:95` |
| `dshpc.max_artifact_files` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:147` |
| `dshpc.max_jobs_global` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:33` |
| `dshpc.max_jobs_per_user` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:34` |
| `dshpc.max_jobs_queued_global` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:36` |
| `dshpc.max_parallel_steps` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:126` |
| `dshpc.max_queued_jobs_global` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:35` |
| `dshpc.max_retries` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:40` |
| `dshpc.max_spec_bytes` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `process.R:24`, `quotas.R:38` |
| `dshpc.max_steps_per_job` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:37` |
| `dshpc.memory_reserve_mb` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:56` |
| `dshpc.min_free_disk_bytes` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:179` |
| `dshpc.mode` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `delegation.R:48` |
| `dshpc.node_id` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:53` |
| `dshpc.node_memory_mb` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:55` |
| `dshpc.oom_throttle_hours` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:60` |
| `dshpc.oom_throttle_max_concurrent` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:61` |
| `dshpc.path_mappings` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:117` |
| `dshpc.pending_timeout_hours` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:41` |
| `dshpc.plugin_packages` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `plugins.R:123` |
| `dshpc.publisher_packages` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `plugins.R:122` |
| `dshpc.queue_visibility` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `tracking.R:14` |
| `dshpc.runner_max_log_bytes` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:29` |
| `dshpc.runner_overrides` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `quotas.R:122` |
| `dshpc.runner_registry_autosync` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `quotas.R:120`, `runner_registry.R:95` |
| `dshpc.runner_registry_paths` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `quotas.R:118`, `runner_registry.R:100` |
| `dshpc.runner_registry_sync_secs` | Capability installation: selects and pins local executable/model/provider dependencies; prepare once. | `quotas.R:121`, `runner_registry.R:106` |
| `dshpc.runtime_revision` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `interface.R:428`, `quotas.R:47` |
| `dshpc.scheduler` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:45` |
| `dshpc.scheduler_scan_limit` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:62` |
| `dshpc.site_default_pool_id` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:49` |
| `dshpc.slurm_account` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:71` |
| `dshpc.slurm_extra_args` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:74` |
| `dshpc.slurm_partition` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:70` |
| `dshpc.slurm_qos` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:72` |
| `dshpc.slurm_request_optional_gpus` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:75` |
| `dshpc.slurm_sacct` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:67` |
| `dshpc.slurm_sbatch` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:65` |
| `dshpc.slurm_scancel` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:68` |
| `dshpc.slurm_sinfo` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:69` |
| `dshpc.slurm_squeue` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:66` |
| `dshpc.slurm_time` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:73` |
| `dshpc.sqlite_filesystem` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `topology.R:55` |
| `dshpc.sqlite_host_id` | Security / installation: protects credentials, execution identity, transport or storage isolation; no study policy. | `topology.R:14` |
| `dshpc.step_cache` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `step_cache.R:9` |
| `dshpc.units_file` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `units.R:13` |
| `dshpc.worker_autostart` | Compute installation: node scheduler, backend or worker deployment; no per-study registration. | `quotas.R:54`, `zzz.R:70` |
| `dshpc.worker_leader_ttl_secs` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:44` |
| `dshpc.worker_poll_secs` | Capability / installation: resource capacity, retry or availability bound; does not gate statistics. | `quotas.R:43` |
| `nfilter.subset` | Standard dsBase disclosure setting; shared defaults, no imaging override. | `policy.R:10`, `policy.R:9` |

## Dynamic aliases and environment-only inputs

`dsimaging.analysis.container_image_<runner>` and `DSIMAGING_CONTAINER_IMAGE_<RUNNER>`
select a pinned container per installed runner; `DSIMAGING_MODELS` selects the
model root. Standard AWS credential/endpoint/region variables configure storage
access. USER / OS user names are internal job ownership only. None are aggregates.
`dsimagingstore.object_head`, `.object_reader`, `.object_lister`, `.resource_mapper`
are trusted server storage adapters; analysts cannot set them through an imaging
method. `dsimaging.voxel.limits` contains kernel_radius, voxel_batch, input_voxels,
output_bytes, memory_mb and timeout_secs: denial-of-service/resource bounds,
not minimum-patient statistics. The `container_image_` prefix in the inventory
represents the dynamic runner suffix family.

The client temporarily disables datashield.progress, datashield.errors.print and
progress_enabled during imaging transport, restoring them on exit. This prevents
expressions or site diagnostics from printing private routes. The optional
summary conveniences require installed dsBaseClient and inherit its defaults.

The dsHPC list inventories dev/0.5.0 (3b32860) and its ordinary node/worker options;
dsHPC source was not changed by this job. Execution-unit resource snapshots and
operator config files can carry the same deployment settings. DSI default
connection discovery is an ordinary client convention, not administrator setup.
