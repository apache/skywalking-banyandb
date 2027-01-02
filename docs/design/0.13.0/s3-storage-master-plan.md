<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one or more
  ~ contributor license agreements.  See the NOTICE file distributed with
  ~ this work for additional information regarding copyright ownership.
  ~ The ASF licenses this file to You under the Apache License, Version 2.0
  ~ (the "License"); you may not use this file except in compliance with
  ~ the License.  You may obtain a copy of the License at
  ~
  ~     http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing, software
  ~ distributed under the License is distributed on an "AS IS" BASIS,
  ~ WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  ~ See the License for the specific language governing permissions and
  ~ limitations under the License.
-->

# Lifecycle Stage-Based S3 Storage Offloading for BanyanDB

- **Author**: Sruhvx-jpg
- **Status**: Proposed / Review
- **Target Components**: `banyand/backup/lifecycle`, `banyand/internal/storage`, `banyand/metadata`, `pkg/fs/remote/aws`, `banyand/storage/compactor`
- **Issue**: [apache/skywalking#13989](https://github.com/apache/skywalking/issues/13989)

---

## 1. Overview & Context

BanyanDB natively organizes data progression through sequential lifecycle stages (`resource_opts.stages`: e.g., `hot → warm → cold`), historically routing data across heterogeneous machine tiers via `node_selector` (NVMe for ingest-heavy Hot nodes, SATA SSD/HDD for Warm/Cold nodes). 

This proposal upgrades that tiering architecture by introducing **Lifecycle Stage-Based S3 Offloading**:
When an operator designates a lifecycle stage (e.g., `cold`) with S3 storage, the lifecycle agent stops streaming data to dedicated physical storage nodes over gRPC. Instead, it uploads sealed, aged-out local segment files directly into S3, verifies remote integrity, and prunes local disk blocks. Concurrently, the query engine adapts its execution planner to serve that stage's time window directly from S3 using block-aligned HTTP Range-GETs.

### Governing Design Principles
> 1. *"It should be cost efficient"*
> 2. *"It should be highly configurable with best defualt configration"*
> 3. *"should be industry standard mechanism, can als be inspired if 1 and 2 condition is not satisfied."*
> 4. *"Keep warnings as few and only the necessary ones as possible"*
> 5. *"Build on existing BYDB design if plausible"*

### Key Architectural Decisions (Executive Summary / TL;DR)
1. **Native Metadata Architecture**: All group schemas, retention TTLs, and stage definitions are managed 100% within BanyanDB’s native schema repository (`banyand/metadata`) and node-local configurations with zero external dependencies.
2. **Strict Lifecycle Staged Scope**: Ingestion, active MemTables, and real-time query paths remain untouched on local NVMe. Offloading activates strictly when closed segments transition into an S3-marked stage. Continuous hot-node streaming offloading is explicitly deferred.
3. **Cloud-Agnostic `CloudStorage` Marker**: Adds a clean sub-message (`provider`, `target`, `identity`, `prefix`) to `LifecycleStage`. Authenticates via standard ambient IAM roles (AWS SDK v2 default provider chain) with zero plaintext keys stored in schemas.
4. **Local Cloud Groups Index (`cloud_groups_index.json`)**: A local on-disk fast-lookup index loaded on every lifecycle cycle so cloud-stage routing resolves `(group, cloud_stage)` transitions directly while keeping non-cloud groups out of cloud offload traversal (while physical-tier stages continue normal node-to-node migration).
5. **CRC32C Part Checksums & Anti-PUT Compaction**: Local pre-compaction slashes cloud PUT requests by 90%+. Formal durability requires byte-length match and hardware-accelerated CRC32C checksum verification before local NVMe files are unlinked.
6. **Thanos-Style Crash Recovery Switch**: Checkpoint tracking (`cloud_offload_progress.json`) paired with a 3-mode switch (`auto`, `restart`, `halt-and-alert`) ensures unattended Kubernetes pods never hang on interactive prompts after power cuts or restarts.
7. **Zero-Staging HTTP Range-GET Query Path**: Data nodes never download multi-gigabyte segment archives. Columnar slices (`timestamps.bin`, `fv.bin`) stream on demand via an L1 RAM / L2 NVMe block cache (`FileCache`).
8. **Cross-Replica Compactor & Delayed GC**: Out-of-band maintenance worker merges parts across replica namespaces using native merge algorithms, publishing consolidated manifests with a 1-hour delayed deletion queue protecting active readers.
9. **Encapsulated Dual Upload Strategy & Shared Driver Reuse**: Reuses existing `pkg/fs/remote/aws` (`s3FS`) and `config.S3Config`, adding `Endpoint` and `UsePathStyle` for MinIO/Ceph compatibility. Encapsulates the dual upload strategy (single PUT for < 16 MB vs chunked Multipart Upload for ≥ 16 MB) completely inside `s3FS.Upload()` via AWS SDK v2 `manager.Uploader`. High-level callers (`backup` and `lifecycle`) stay completely decoupled from Multipart Upload state and `upload_id` tokens, calling `fs.Upload(ctx, path, reader)` uniformly. Extends `remote.FS` with targeted optional sub-interfaces (`StatFS`, `RangeReaderFS`, `IncompleteUploadCleaner`), omitting granular `MultipartFS` from public caller interfaces.
10. **Native Cruise Self-Logging**: Each S3 subsystem emits low-volume operational summaries (`Info`) and actionable state alerts (`Warn`/`Error`) through `pkg/logger` under a dedicated child module. Existing native self-logging (`banyand/observability/logging`) stores these lines in the `_monitoring_log` stream group with no schema changes and no new CLI flags.

### Unified Storage Hierarchy & Side Residence Mapping

```
├── Local Active Storage (RAM & NVMe) ─────────────────────────────────┐
│    ├── MemTable (active write buffer in RAM)                         │
│    ├── Active unclosed segments (seg-YYYYMMDD on NVMe)               ├} [STORED LOCALLY]
│    └── cloud_offload_progress.json (ephemeral; pruned after upload)  │
│                                                                      ┘
└── S3 Cloud TSDB (s3://<bucket>/<prefix>/<catalog>/<group>/) ─────────┐
     └── seg-<suffix>/                                                 │
          ├── metadata                                                 │
          ├── sidx/<epoch>.snp                                         ├} [PERMANENT CLOUD]
          └── shard-<shard_id>/                                        │
               ├── manifests/                                          │
               │    ├── CURRENT                     (compactor pointer)│
               │    └── <compaction_id>.snp         (merged manifest)  │
               ├── replicas/<node_id>/                                 │
               │    ├── manifests/<snapshot_id>.snp (replica manifest) │
               │    └── parts/<part_id>/ ──────────────────────────────┐
               │         ├── metadata.json           (part summary)    │
               │         ├── meta.bin                (block offsets)   │
               │         ├── primary.bin             (primary keys)    │
               │         ├── tag.type                (tag types)       ├} [CACHED LOCALLY ON DEMAND]
               │         ├── timestamps.bin          [MEASURE/STREAM]  │
               │         ├── fv.bin                  [MEASURE values]  │
               │         ├── spans.bin               [TRACE spans]     │
               │         └── traceID.filter          [TRACE bloom]     │
               │         └── (Range-GET block slices in FileCache) ────┘
               └── compacted/                                          │
                    └── parts/<part_id>/... (merged cross-replica parts)
```

---

## Subsystem 1: Group Marking & Cloud Storage Schema (`api/proto`, `banyand/metadata`)

### 1. Introduction
The Group Marking & Cloud Storage Schema Subsystem defines how an operator configures and designates a lifecycle stage for cloud offloading within BanyanDB's native metadata repository. It introduces a cloud-agnostic protobuf extension to `LifecycleStage`, maintains a fast-lookup local registry file (`cloud_groups_index.json`) so the agent never scans non-cloud groups, resolves cloud IAM identities securely via the official AWS SDK v2, and provides an optional preflight canary probe to verify cloud permissions before saving schema state.

### 2. How the Design Actually Works

#### Step 1: Protobuf Schema Extension (`api/proto/banyandb/common/v1/common.proto`)
To maintain complete cloud-agnostic neutrality and avoid leaking static credentials into tenant schemas, we introduce the `CloudStorage` sub-message and embed it as the offload marker inside `LifecycleStage`:

```protobuf
message CloudStorage {
  // Cloud provider identifier: "s3", "gcs", "azure"
  string provider = 1 [(validate.rules).string = {in: ["s3", "gcs", "azure"]}];

  // Storage bucket or container name (e.g., "banyandb-cold")
  string target = 2 [(validate.rules).string.min_len = 1];

  // Cloud-agnostic IAM identity:
  // - AWS: IAM Role ARN (e.g. "arn:aws:iam::123456789012:role/StorageRole")
  // - GCP: Service Account email
  // - Azure: Managed Identity Client ID
  string identity = 3;

  // Optional root prefix within the bucket (e.g., "prod-cluster")
  string prefix = 4;

  // Optional toggle to trigger the preflight canary probe on creation/update
  bool verify_on_save = 5;
}

message LifecycleStage {
  string name = 1;                     // e.g. "cold"
  uint32 shard_num = 2;
  IntervalRule segment_interval = 3;
  IntervalRule ttl = 4;
  string node_selector = 5;
  bool close = 6;
  uint32 replicas = 7;

  // ---> THE CLOUD OFFLOAD MARKER:
  CloudStorage cloud_storage = 8;
}
```

#### Step 2: Marker Semantics & Stage Routing
The presence of `cloud_storage` acts as the explicit binary decision fork for the engine:
- **`cloud_storage == nil`**: Standard local physical tier. Data routes across bare-metal data nodes via `node_selector: "type=warm"` (Hot on NVMe, Warm on SATA SSD).
- **`cloud_storage != nil`**: Marked cloud stage. The lifecycle agent bypasses data-node gRPC streaming and offloads segment files straight into the designated cloud bucket.
- **Stage Resolution Invariants**:
  - **Cumulative TTL**: Cloud stages still contribute their `ttl` to accumulated TTL for any subsequent physical stage, matching `pub.ResolveStageResourceOpts` on data nodes so lifecycle removal cutoffs never fire early.
  - **Explicit `node_selector` on Cloud Stages**: Only cloud stages with an empty `node_selector` are skipped during data-node (`pub.ResolveStageResourceOpts`) and lifecycle (`parseGroup`) source-stage matching. If a physical node matches an explicit `node_selector` on a cloud stage (for example, after `UpdateGroup` attaches `cloud_storage` to an existing `cold` stage), data-node resolution keeps that stage's interval/TTL and lifecycle stage resolution returns no next stage rather than falling back to `Stages[0]`.

#### Step 3: Local Fast-Lookup Index File (`cloud_groups_index.json`)
To ensure the Cloud Offload Agent never has to traverse the entire catalog or inspect non-cloud group directories, `banyand/cloud.IndexService` subscribes to `schema.KindGroup` events on data/standalone nodes and maintains a lightweight local index file (configured via `--cloud-groups-index-path`, default `<property-root-path>/property/cloud/cloud_groups_index.json`). Each node must use its own property root, as for its property database; the index directory is created with mode `0700`.

```json
{
  "updated_at_nanos": 1741764000000000000,
  "groups": [
    {
      "name": "sw_metric",
      "catalog": "CATALOG_MEASURE",
      "cloud_stage": "cold",
      "provider": "s3",
      "target": "banyandb-cold",
      "prefix": "prod-cluster"
    }
  ]
}
```
- **Lifecycle**: Synced on startup via `GroupRegistry().ListGroup` and rewritten atomically using `pkg/fs.FileSystem.WriteAtomic` (temporary file, file sync, rename, parent-directory sync) on every cloud-backed group create/update/delete (skipping disk writes for non-cloud groups). Groups with multiple cloud stages emit one deterministically sorted entry per `(group, cloud_stage)`.
- **Single-Writer Ownership & Agent Fallback**: `IndexService` on the data/standalone node is the sole on-disk writer of `cloud_groups_index.json`. On every lifecycle cycle, the unified lifecycle agent still lists staged groups for physical-tier (`node_selector`) migrations and reads `cloud_groups_index.json` read-only to resolve `(group, cloud_stage)` transitions into the cloud offload path. If the file is missing, unreadable, or momentarily behind live metadata, the agent builds or refreshes an **in-memory** fallback via `GroupRegistry().ListGroup` + `BuildIndex` and never writes `cloud_groups_index.json` or its `.tmp` sibling, preventing stale overwrites or rename races with `IndexService`.

#### Step 4: Schema Validation Guardrails
Before accepting a group creation or schema update (`bydbctl group create/apply` or schema import), `api/validate` (`validateStageCloudStorage`, `GroupUpdate`), `banyand/metadata/schema/property/client.go` (`UpdateGroup`), and `pkg/transfer/importer/schemadiff.go` (`updateRejection`) enforce strict policy rules:
1. **Stage 0 (Hot) Ingestion Guard**: The primary ingestion stage (Root `resource_opts`) **MUST NOT** define `cloud_storage`, and lifecycle stages named `"hot"` (case-insensitive) and `CATALOG_PROPERTY` groups are rejected if `cloud_storage` is set. Cloud offloading is legal strictly on non-hot transition stages.
2. **Sealed Boundary Mandate**: Any stage carrying `cloud_storage` must set `close = true`, guaranteeing that unsealed, actively mutating segments are never streamed to object storage.
3. **Immutability of Persistent Storage Identity**: Once a stage carries `cloud_storage`, removing/renaming that stage, clearing `cloud_storage`, or mutating `provider`, `target`, or `prefix` via `UpdateGroup` is blocked to prevent orphaned cloud segments (keeping `Group.ResourceOpts.Stages` as the single source of truth; `identity` and `verify_on_save` remain mutable). Destructive cleanup uses `DeleteGroup` (`dry_run`/`force`), and relocating offloaded data belongs in a dedicated future migration workflow.

#### Step 5: Secure Identity Authorization & Resolution
At runtime, BanyanDB resolves authentication without storing or exposing static secret keys:
- **Authorization**: When RBAC is enabled, creating a group with `cloud_storage` or modifying any stage's `cloud_storage` on `UpdateGroup` requires global `cluster:admin` (`auth.PermissionClusterAdmin`), preventing per-group `schema:write` users from binding arbitrary buckets or assuming another tenant's IAM role; non-cloud updates (e.g., `ttl`, `replicas`) remain allowed for group `schema:write`. When RBAC is disabled, all callers are already cluster-trusted (matching `Snapshot`/`Export`/`Import`), and bucket-to-role isolation is enforced by cloud IAM policies.
- **Encryption at Rest**: Bucket-level default SSE-S3 and SSE-KMS work transparently without schema fields. On SSE-KMS buckets, the IAM role must also grant `kms:GenerateDataKey` and `kms:Decrypt`, which the preflight probe verifies automatically during `PutObject` and `GetObject`.
- **Node Scope**: Liaison nodes remain stateless and credential-free. Data Nodes (Range-GET queries + delegated preflight probe via `banyand/cloud.ProbeService`), Lifecycle Agent sidecars (segment offload/verify/MPU abort), and Compactor nodes (cross-replica merge + delayed GC) are the storage-tier processes that assume `identity`.
- **Provider Resolution** (S3 implemented first; GCP/Azure wired when those drivers join lifecycle offloading):
  - **AWS (`s3`)**: `config.LoadDefaultConfig` + `stscreds.NewAssumeRoleProvider` for IAM Role ARN (defaults to ambient node IAM role / IRSA when blank).
  - **GCP (`gcs`)**: Service Account impersonation via `impersonate.CredentialsTokenSource` (`TargetPrincipal: identity`, requiring `roles/iam.serviceAccountTokenCreator`, falling back to ambient ADC / GKE Workload Identity).
  - **Azure (`azure`)**: User-Assigned Managed Identity via `azidentity.NewManagedIdentityCredential` (`ClientID(identity)`) or AKS Workload Identity, scoped via Azure RBAC at storage account/container level.

#### Step 6: Optional Preflight Storage Probe (The "Paytm 1-Rupee Test")
When enabled (via `--verify-cloud-storage` CLI flag or `verify_on_save: true` in schema; `--skip-verification` disables it client-side), Liaison runs static validation and RBAC checks first, then delegates a lightweight 3-step canary probe over `api/data.TopicCloudStorageProbe` to **1 healthy Data Node** (matching `stage.node_selector`, falling back to the preceding stage's `node_selector`, then to any node in `HealthyNodes()`, or in-process `queue.Local()` in standalone mode) before committing the schema. On `UpdateGroup`, probing is diff-gated to stages where `cloud_storage` was added, `identity` rotated, or `verify_on_save` toggled `false → true`. Currently `"s3"` is supported for live probing (`"gcs"` and `"azure"` return an explicit unsupported-provider error until their drivers are wired):
1. **PUT**: `client.PutObject(ctx, "<prefix>/.banyandb_probe_<hex>", payload)` $\to$ Verifies write permission (`s3:PutObject`).
2. **GET**: `client.GetObject(ctx, "<prefix>/.banyandb_probe_<hex>")` $\to$ Verifies read permission (`s3:GetObject`) and payload round-trip (best-effort delete cleanup on failure).
3. **DELETE**: `client.DeleteObject(ctx, "<prefix>/.banyandb_probe_<hex>")` $\to$ Verifies cleanup permission (`s3:DeleteObject`).

If any operation returns an error (e.g. `403 AccessDenied`, `404 NoSuchBucket`), the schema create/update is rejected with `FailedPrecondition` and nothing is persisted to `SchemaRegistry`.

### 3. Theoretical Failures & Edge Cases

| Failure Mode / Edge Case | System Impact | Mitigation & Recovery |
| :--- | :--- | :--- |
| **`cloud_groups_index.json` Corruption or Deletion** | Agent cannot read local index. | `IndexService` rebuilds the on-disk file from `GroupRegistry().ListGroup` at data-node startup and on cloud-group schema events. If the lifecycle agent sees a missing or corrupt file at runtime, it builds an in-memory fallback without writing to disk so it never races with `IndexService`. |
| **Invalid IAM Role / Missing Permissions** | Offloader or Query engine fails with 403 Access Denied. | Optional preflight probe catches core permission gaps (`s3:PutObject`, `s3:GetObject`, `s3:DeleteObject`) at schema creation. Scheduled orphan Multipart Upload cleanup additionally requires `s3:ListBucketMultipartUploads` (bucket) and `s3:AbortMultipartUpload` / `s3:ListMultipartUploadParts` (object) on the lifecycle role; if absent, the sweep logs a warning and increments an error meter without blocking offloading. |
| **Transient Network Outage During Preflight Probe** | Schema creation could hang or fail intermittently. | Preflight probe has a strict 5-second context timeout with full-jitter retry; if network is unreachable, operator can pass `--skip-verification` or set `verify_on_save=false` to unblock offline deployments. |
| **Operator Attempts Hot Stage Offloading** | Violates staged offload architectural boundary. | Protobuf schema omits `cloud_storage` from root `resource_opts`, and `api/validate` rejects `cloud_storage` on stages named `hot` (case-insensitive). |
| **Bucket Non-Existent or Region Mismatch** | S3 API returns 301 Moved Permanently or 404 NoSuchBucket. | AWS SDK v2 auto-resolves bucket region if endpoint is regional, and preflight probe immediately flags non-existent buckets before group creation succeeds. |

#### Cruise Logging Contract
- **Modules & Levels**: `cloud.index` (`Info`, `Error`), `cloud.probe` (`Info`, `Error`).
- **When**: `Info` fires once on `cloud_groups_index.json` startup/reconcile rebuild (`1` row) and once per preflight canary probe completion; `Error` fires on index write failure or probe failure. Never logs per routine group metadata lookup or non-cloud group update.
- **What (Required Fields & Bound)**: `op_id`, `group`, `provider`, `target`, `duration`, and `err` (on failure); `<= 1` row per rebuild or probe invocation (`<= 1,024 B/row`).

### 4. Conclusion
Subsystem 1 decouples physical cloud credentials from tenant schemas while establishing a clean, cloud-agnostic marker (`cloud_storage`). By maintaining a fast-lookup local index (`cloud_groups_index.json`), enforcing compile-time protobuf validation, and offering an optional 3-step preflight probe, it guarantees that only valid, reachable, and properly permissioned storage stages can ever be registered in BanyanDB.

---

## Subsystem 2: Agent for Cloud Offloading (`banyand/backup/lifecycle`)

### 1. Introduction
The Agent for Cloud Offloading is the **one-way data migration engine** embedded in BanyanDB's existing lifecycle agent. It identifies closed segments that have aged out of their preceding stage (e.g., `hot` or `warm`) into a cloud-designated stage (e.g., `cold`). It safely packages and streams those immutable parts into S3 object storage, audits remote durability via CRC32C part checksums, and prunes local NVMe blocks without data loss or reader interruption.

### 2. How the Design Actually Works

#### Step 1: Stage Resolution via Fast-Lookup Index
1. On every scheduled lifecycle cycle, the unified lifecycle agent reads the index at `--cloud-groups-index-path` (default `<property-root-path>/property/cloud/cloud_groups_index.json`) read-only, refreshing it in memory without writing to disk if missing, unreadable, or lagging live group metadata.
2. Ordinary physical-tier stages (`cloud_storage == nil`) continue through standard `node_selector` routing. For each staged group whose next stage matches an entry in the loaded `GroupsIndex` (`LookupStage(group, target_stage)`), `parseGroup` bypasses `NewStageSelector` / `QueueClient` discovery and routes the group into the cloud offload path, keeping non-cloud groups out of cloud offload traversal.
3. For each cloud-routed group, it inspects local closed segments (`seg-YYYYMMDD`). When a segment's time boundary exceeds its current stage TTL, the agent branches to the **Agent for Cloud Offloading**.

#### Step 2: Pre-Upload Part Compaction (Default: Enabled)
To prevent S3 PUT bill shock, the agent runs BanyanDB's native LSM merger locally on the sealed segment before hitting the network:
- **Consolidation**: Merges all small, flushed parts in each shard into **one optimized part** per shard.
- **Trace Secondary Indexes (`sidx`)**: For Trace shards, pre-upload compaction MUST co-compact every companion `<shard>/sidx/<index_name>/<part_id>` part set into `<dst>/sidx/<index_name>/<dst_part_id>` under the exact same `dstPartID` as the compacted core part so ordered trace queries remain intact.
- **Fault Isolation & Scratch Cleanup**: Opening or merging a corrupt/unreadable local part must convert any panic into a shard-level error and always remove the temporary `banyandb-cloud-compact-*` scratch directory so one damaged shard never crashes the lifecycle process or starves unrelated groups.
- **Cost Reduction**: Slashes S3 PUT requests by 85–95% compared to uploading raw micro-flushes.
- **Configurability**: Controlled by `--lifecycle-pre-upload-compact=true` (Default: `true`). If disabled by the operator (`false`), raw parts stream directly to S3 as-is.

#### Step 3: Streamlined Part Streaming via Encapsulated Upload
The agent streams sealed parts to the remote bucket under `s3://<bucket>/<prefix>/<catalog>/<group>/seg-<suffix>/shard-<shard_id>/replicas/<node_id>/`:
- **Caller-Agnostic Upload Primitive**: The offloader caller does not manage multipart upload lifecycles, chunk tokens, or branch between single PUT and MPU. It uniformly calls `fs.Upload(ctx, remotePath, reader)`.
- **Encapsulated Dual Strategy in `s3FS.Upload()`**:
  - **Lightweight Components (< 16 MB)**: Handled transparently by the driver via single `PutObject` calls (e.g. `meta.bin`, `bloom-0`).
  - **Heavy Column Blocks (≥ 16 MB)**: Handled transparently by the driver via AWS SDK v2 `manager.Uploader` in 8 MB chunks streamed concurrently with bounded memory buffers (`PartSize: 8MB`, `Concurrency: 4-8`).
- **File-Level Local Checkpointing (`cloud_offload_progress.json`)**: Checkpoints uploaded immutable files locally on NVMe strictly for crash resumption, decoupling the checkpoint from raw in-flight S3 MPU chunk state. Written atomically via temp-file rename (`.tmp` $\to$ `.json`):
  ```json
  {
    "group": "sw_metric",
    "segment": "seg-20260601",
    "shard_id": 0,
    "epoch": 2,
    "first_timestamp": 1741764000000,
    "last_timestamp": 1741850399000,
    "total_records": 1050,
    "status": "UPLOADING",
    "current": "parts/0001/timestamps.bin",
    "upnext": "parts/0001/fv.bin",
    "completed_files": [
      "parts/0001/meta.bin"
    ]
  }
  ```

#### Step 4: Configurable Crash Recovery Switch (`--lifecycle-resume-mode`)
When the agent starts, it checks for an existing `cloud_offload_progress.json`. To prevent unattended background pods from hanging on interactive prompts, recovery behavior is governed by a 3-way switch:
- **`auto` (Default)**: Inspects checkpointed part files. For files marked completed, verifies remote presence via `Stat(ctx, path)` (byte size and checksum match). Uncompleted or interrupted file uploads are restarted cleanly from byte 0 via `fs.Upload()`, while dangling S3 MPU sessions are reaped by the background MPU garbage collector.
- **`restart`**: Aborts active migrations, deletes any staged uncommitted part files under that segment prefix, clears `cloud_offload_progress.json`, and restarts migration of the segment fresh from Part 1.
- **`halt-and-alert`**: Freezes migration on the impacted group, increments the error meter (`pkg/meter`), and alerts the operator for manual verification via `bydbctl`.
- **Shared Lifecycle `progress.json` Isolation**: When a cloud-staged group is intentionally skipped or frozen (e.g., pending upload wiring or `halt-and-alert`), lifecycle's shared `progress.json` records it in a separate `skipped_groups` set rather than `completed_groups` and excludes `skipped_groups` from `AllGroupsNotFullyCompleted`. Local cloud segments remain untouched, while `progress.json` still cleans up at cycle end so ordinary physical-tier groups on the same node continue migrating on subsequent cycles.

#### Step 5: Part Checksum Verification & Safe Local Pruning
Formal durability verification is established through a 3-phase CRC32C checksum lifecycle:
1. **Local Computation**: As the agent reads the local part from NVMe to stream it, it calculates hardware-accelerated `localCRC32C` in memory.
2. **In-Flight Cloud Enforcement**: The agent attaches `localCRC32C` to the S3 upload request (`x-amz-checksum-crc32c`). S3 calculates the checksum on the fly; if network corruption or bit rot occurs in transit, S3 **rejects the upload immediately with a `400 BadDigest` error**.
3. **Post-Upload Formal Verification**: The agent issues a zero-egress `HeadObject` call to S3 and verifies:
   - **Byte-Length Match**: Remote `ContentLength` matches the local part component byte size exactly.
   - **Checksum Match**: Remote `ChecksumCRC32C` matches `localCRC32C` identically.

Only after **100% of the parts** in the shard pass their checksum verification does the agent commit the snapshot:
1. **Pre-Manifest Schema Sync**: The agent verifies that the immutable schema snapshot (`schemas/rev-<revision>.json`) is durable in S3 **before** publishing the manifest, eliminating any crash window with un-decodable data.
2. **Snapshot Manifest Publication**:
   - The agent writes an immutable snapshot manifest: `shard-<shard_id>/replicas/<node_id>/manifests/<snapshot_id>.snp` (embedding `schema_revision: <revision>`) via `s3.PutObject(..., IfNoneMatch: "*")`.
3. **Autonomous Local Pruning**:
   - Each replica verifies that its own snapshot manifest and constituent parts are durably confirmed in S3 before pruning local NVMe files (`os.RemoveAll`).
4. `cloud_offload_progress.json` is deleted from disk.

#### Independent Replica Offloading & Local Pruning Policy

In multi-replica cluster deployments (`replicas > 0`):
1. **Independent Per-Replica Offloading (Zero Cross-Node Coordination)**:
   - Each Data Node's lifecycle agent independently uploads its local closed snapshot under its own replica-specific path using its stable node ID:
     `shard-<id>/replicas/<node_id>/parts/<part_id>/`
     `shard-<id>/replicas/<node_id>/manifests/<snapshot_id>.snp`
   - This preserves BanyanDB's existing independent replica model. It eliminates the need for an ingestion primary, primary election, promotion hooks, or cross-node write counters. Replicas never collide in S3 because their namespaces are completely isolated.
2. **Node Restart & Checkpoint Reconciliation**:
   - A restarted node continues using the same stable `replicas/<node_id>/` namespace.
   - It reconciles its local checkpoint (`cloud_offload_progress.json`) with committed remote state in its replica folder, resuming missing part files without re-uploading completed ones.
3. **Autonomous Local Pruning**:
   - Each replica verifies that its own snapshot manifest (`replicas/<node_id>/manifests/<snapshot_id>.snp`) and all its constituent parts are durably confirmed in S3 (matching byte count and CRC32C checksums).
   - Once remote durability of its own snapshot is verified, the replica safely prunes its local NVMe files. Pruning is 100% autonomous per node—no cross-replica coverage checks or sync barriers required.
   - **Configurable Pruning Toggle**: Adhering to Principle 2, pruning is governed by `--lifecycle-prune-local-replicas=true` (Default: `true` to reclaim NVMe disk). Operators can set this to `false` to retain local replica copies on disk alongside S3 for local fallback.

### 3. Backlog Observability & Backpressure Policy

To prevent un-uploaded segments from exhausting local disk during remote storage stalls, network degradations, or outages, the agent pairs real-time degraded-upload detection with strict multi-tier backpressure policies.

> **Operational Principle (Minimal, High-Signal Alerting)**: Warnings and alarms are kept minimal and strictly restricted to actionable failure thresholds. Transient background retries remain silent to eliminate alert fatigue and log spam; warnings surface only when sustained degradation directly threatens system stability.

#### 1. Defining Slow S3 Uploads & Macro/Micro Observability Warnings

##### Micro-Level Warnings (Socket & Request Layer)
These emit log warnings for possible network or provider degradation at the individual transfer level:
1. **Low-Speed Tripwire (`http_low_speed_limit`)**:
   - If average transfer throughput drops below `2 MB/s` for a sustained window of `30 seconds`, the agent emits a structured log warning.
2. **Rate Throttling Spikes (`503 SlowDown` / `429 Too Many Requests`)**:
   - If >5% of HTTP PUT requests are throttled over a 1-minute window, the remote endpoint is flagged as rate-limited, activating AWS SDK v2 full-jitter exponential backoff and reducing concurrent upload streams.

##### Macro-Level Warning (Pipeline & SLA Layer)
This detects systemic failure where remote offloading falls behind local data generation:
1. **Segment Duration SLA Breach**:
   - Triggered when:
     $$\text{Segment Upload Duration} > \text{Segment Interval}$$
   - *Severity*: **Critical**. If uploading a 1-day segment takes longer than 1 day, the upload drain rate is mathematically slower than the local generation rate, and backlog accumulation is guaranteed. The agent increments `banyandb_lifecycle_upload_sla_breach_total` and fires a critical cluster alert.

#### 2. Upload Backlog Observability
Adhering to Principle 4, observability is kept lean and noise-free. The offloader instruments native meters via `pkg/meter` (Gauges and Counters) alongside structured JSON logs:
- `lifecycle_pending_upload_bytes`: Gauge tracking total byte volume of sealed local segments awaiting S3 upload.
- `lifecycle_oldest_pending_segment_seconds`: Gauge tracking elapsed seconds since the oldest uncommitted segment was sealed.
- `storage_local_disk_free_bytes`: Gauge tracking real-time remaining storage capacity on the local data volume.
- `lifecycle_upload_sla_breach_total`: Counter tracking critical SLA breach events.
- `lifecycle_remote_quota_exceeded_total`: Counter tracking non-retryable remote storage quota or disk-full rejections (`QuotaExceeded`, `507 Insufficient Storage`).

#### 3. Multi-Tier Backpressure Rules
Because local segments are strictly retained until full remote manifest commit (via `manifests/CURRENT`), prolonged S3 outages trigger automatic system-wide self-protection:

1. **Local Compactor (High Watermark: <20% Free Disk)**:
   - When local free disk space drops below `20%`, background local LSM compactions are **immediately paused**.
   - *Rationale*: Merging files temporarily requires up to 2× scratch space ($A + B + C$ alive simultaneously). Pausing compaction eliminates this temporary space spike.
2. **Ingestion (Emergency Watermark: <5% Free Disk)**:
   - When free disk space drops below `5%`, the ingest gateway triggers backpressure (rate-limiting or temporarily rejecting incoming write batches with `RESOURCE_EXHAUSTED`).
   - *Rationale*: Prevents unhandled OS `ENOSPC` (No space left on device) crashes that corrupt write-ahead logs and active MemTables.
3. **Remote Storage Quota Exhaustion (`QuotaExceeded` / `507 Insufficient Storage`)**:
   - When S3-compatible storage (e.g., MinIO, Ceph RGW) rejects an upload due to a bucket quota or backend disk-full error, the offloader treats it as **non-retryable** (zero SDK retries), immediately aborts the active Multipart Upload (`LeavePartsOnError: false`), retains local segments, trips a cooldown circuit breaker for that target/group, logs a critical error, and increments `lifecycle_remote_quota_exceeded_total`.
   - Retaining segments locally causes the `<20%` and `<5%` local-disk watermarks above to automatically propagate backpressure upstream to compaction and ingestion until remote space or quota is restored.

#### Cruise Logging Contract
- **Module & Levels**: `lifecycle.cloud-offload` (`Info`, `Warn`, `Error`).
- **When**: `Info` fires **once per offloaded segment** at snapshot commit (`1` row whether the segment holds 2 files or 200 files); `Warn`/`Error` fires only on disk-watermark state transitions (`<20%`, `<5%`), quota/throttle circuit-breaker trips, or sustained low-speed/SLA breaches — never per part, file, or S3 request.
- **What (Required Fields & Bound)**: `op_id`, `group`, `catalog`, `segment`, `shards`, `parts_in`, `parts_out`, `files`, `bytes`, `duration`, `pruned`; Docker E2E asserts `Info` count equals offloaded segment count (`O(1)` per segment, `<= 1,024 B/row`).

### 4. Theoretical Failures & Edge Cases

| Failure Mode / Edge Case | System Impact | Mitigation & Recovery |
| :--- | :--- | :--- |
| **Agent Crash Mid-Upload** | Incomplete segment in S3; orphaned Multipart Upload chunks. | Governed by `--lifecycle-resume-mode=auto|restart|halt-and-alert`. In `auto` mode, the agent re-uploads only missing files from byte 0 while the scheduled Multipart Upload garbage collection sweep reaps orphaned sessions later. In `restart` mode, the agent immediately purges incomplete Multipart Uploads under its own replica segment prefix via `IncompleteUploadCleaner` before re-uploading. |
| **Crash Before `CURRENT` Manifest Swap** | Unreferenced parts resting in S3. | **Zero reader corruption**: Readers resolve active parts strictly via `manifests/CURRENT`. A background garbage collection sweep identifies and deletes prefixes lacking an active manifest reference. |
| **S3 503 SlowDown / Rate Limiting** | Migration pipeline stalls under S3 request throttling. | Client utilizes AWS SDK v2 full-jitter exponential backoff `(full jitter: randomized sleep between 0 and exponential ceiling to prevent thundering herds)`. |
| **S3 Quota Exceeded / Storage Full (`QuotaExceeded`, `507`)** | On-prem S3 bucket quota or underlying volume is full; retries would cause request storms. | Classified as **non-retryable** in the S3 driver (`IsErrorRetryable` $\to$ `false`). Offloader aborts the active upload cleanly, keeps local segments intact, trips a target cooldown circuit breaker, increments `lifecycle_remote_quota_exceeded_total`, and lets local `<20%` / `<5%` watermarks propagate backpressure. |
| **Prolonged Remote Storage Outage / Slowdown** | Uncommitted segments pile up on local disk, risking disk exhaustion. | Strict FIFO offload with low-speed log warning (2 MB/s for 30s); pauses local compaction at <20% disk to eliminate 2× scratch spike; throttles ingestion at <5% disk to prevent node panics. |
| **Node Crash / Restart Mid-Upload** | Interrupted upload session for a replica. | Restarted node continues using its stable `replicas/<node_id>/` namespace, audits `cloud_offload_progress.json`, and resumes uploading missing parts without re-uploading completed ones. |
| **Local Disk Exhaustion During Pre-Compaction** | Machine runs out of scratch space before uploading. | Pre-compaction streams with bounded memory (128–256 MB buffer ceiling) or writes to a dedicated scratch volume (`--lifecycle-scratch-dir`) monitored by low-watermark safety checks. |
| **Corrupt Local Part During Pre-Compaction** | Truncated or unreadable `metadata.json` would panic the lifecycle process and leak scratch directories. | Each catalog's `CompactParts` recovers panics into returned shard errors and `compactShardParts` removes its temporary scratch directory on error, isolating failure to the affected shard. |
| **Schema Deletion During Migration (Orphan Rows)** | Schema removed while segment is queued for S3 upload. | Native orphan handling routes deleted measure/stream rows to the local orphan archive (`--migration-orphan-policy=archive`), allowing remaining valid columnar parts to upload cleanly. |

### 5. Conclusion
The Agent for Cloud Offloading provides a linear, crash-resilient ingress path into object storage. Governed by strict design principles, it couples pre-upload compaction with a 3-way configurable recovery switch (`auto`, `restart`, `halt-and-alert`), atomic `manifests/CURRENT` CAS pointer commits, and hardware-accelerated CRC32C part checksum verification, ensuring local NVMe blocks are only reclaimed after remote cloud durability is 100% verified.

---

## Subsystem 3: Crash Recovery & Orphan Session Manager (`banyand/backup/lifecycle`)

### 1. Introduction
The Crash Recovery & Orphan Session Manager is the **fail-safe state reconciler** for the Cloud Offloader. When a data node or agent process crashes, restarts, or loses network connectivity mid-transfer, this engine audits residual state from `cloud_offload_progress.json`, cleans up dangling S3 Multipart Uploads (MPUs), and executes a configurable recovery policy (`auto`, `restart`, `halt-and-alert`) without hanging unattended background services.

### 2. Industry Standard Provenance
This subsystem is modeled directly on proven, battle-tested cloud storage patterns in real-world distributed databases:
1. **Thanos & Prometheus TSDB (`thanos.shipper.json`)**: Checkpoint-driven upload resumption where the shipper verifies existing S3 blocks via metadata calls and resumes without re-uploading finished blocks.
2. **Apache Doris & ClickHouse (Rowset S3 Publisher)**: 24-hour MPU lifecycle cleanup where background sweeps abort abandoned multipart sessions older than 24 hours to prevent cloud billing leaks.
3. **Snowflake & Databricks AutoLoader**: The 3-mode recovery switch (`auto`, `restart`, `halt-and-alert`) decoupling automatic idempotent retry from clean-slate restarts and circuit-breaking alerts.

### 3. How the Design Actually Works

#### Step 1: Startup Interruption Audit
Before initiating any new segment migration, the lifecycle agent inspects its local catalog directory for residual checkpoint state:
`<root-path>/cloud_offload_progress.json`

- **If missing**: Clean startup. The agent proceeds to normal scheduled offloading.
- **If present**: An interrupted session is detected. The agent immediately halts new migrations for that group and routes execution into the recovery pipeline.

#### Step 2: The Recovery Mode Switch (`--lifecycle-resume-mode`)
To prevent headless Kubernetes pods from freezing on interactive prompts, the operator governs recovery behavior via an explicit CLI flag:

```bash
lifecycle \
  --lifecycle-resume-mode=auto \        # Options: auto | restart | halt-and-alert (Default: auto)
  --lifecycle-orphan-mpu-ttl=24h        # Max age before aborting dangling S3 MPU sessions
```

##### Mode A: `auto` (Default & Production Baseline)
1. **File-Level Resume & Remote Durability Verification**: For all part files flagged as completed in `cloud_offload_progress.json`, issues `Stat` calls (`s3.HeadObject`) to verify they exist in S3 with matching byte sizes. Any file that failed mid-upload is cleanly re-uploaded via `fs.Upload()`.
2. **Seamless Resumption**: Skips confirmed part files and resumes uploading only the missing files.
3. **Commit & Clean**: Swaps `manifests/CURRENT` pointer, verifies 100% segment integrity, unlinks local NVMe files, and deletes `cloud_offload_progress.json`.

##### Mode B: `restart` (Clean Slate)
1. **Remote Purge**: If the backend implements `remote.IncompleteUploadCleaner`, calls `AbortIncompleteUploads(ctx, replicaSegmentPrefix, 0)` strictly scoped to `<prefix>/<catalog>/<group>/seg-<suffix>/shard-<id>/replicas/<node_id>/` (only after stopping and draining uploads for that segment and establishing exclusive ownership of the replica prefix, including fencing any previous process using the same node ID). Cleanup uses a separate bounded context and verifies reclamation as described below. On cleanup failure, retain the checkpoint and retry or alert; do not reset local state or start replacement uploads. After successful cleanup, delete staged part files under that prefix in S3.
2. **Local Reset**: Deletes `cloud_offload_progress.json`.
3. **Fresh Execution**: Re-queues the sealed segment for clean, full pre-compaction and upload from Part 1.

##### Mode C: `halt-and-alert` (Strict Manual Inspection)
1. **Circuit Breaker**: Freezes offloading for the affected group to prevent race conditions or cascading failures. Other non-impacted groups continue operating normally.
2. **Telemetry & Observability**: Increments native error meter `lifecycle_interrupted_session_total` (`pkg/meter`) and logs a structured error with exact resume tokens.
3. **Manual Operator Release**: Waits for an operator to resolve the session manually via `bydbctl` or by clearing the checkpoint file:
   ```bash
   bydbctl lifecycle resume --group=sw_metric --segment=seg-20260601 --mode=auto
   ```

#### Step 3: Scheduled S3 Multipart Upload Garbage Collector
Because `s3FS.Upload()` encapsulates `manager.Uploader` and never returns `upload_id` to callers, incomplete Multipart Upload cleanup operates in two explicit layers:
- **In-Process Errors & Cancellation**: `manager.Uploader` keeps `LeavePartsOnError: false` (default), which attempts abort on failure but does not guarantee cleanup. The SDK uses the upload context for abort and ignores abort errors; cancellation, network failures, or denied permissions can therefore leave orphaned parts even without a process crash. The scheduled sweep covers these leftovers as well as hard crashes. Any driver-level cleanup retry must use its own bounded context rather than the canceled upload context. See the [SDK implementation](https://github.com/aws/aws-sdk-go-v2/blob/main/feature/s3/manager/upload.go).
- **Hard Crashes (`SIGKILL` / OOM / Node Reboot)**: Uncommitted Multipart Upload chunks remain invisible to normal `ListObjects`/`DeleteObject` calls and consume billable storage indefinitely until explicitly aborted. S3 itself acts as the source of truth for active upload IDs.
- **Explicit Scheduled Sweep**: Orphan cleanup is **not immediate** after a crash in `auto` mode—it runs strictly as a **scheduled background sweep** on agent startup and on a periodic 24-hour ticker. If the backend implements `remote.IncompleteUploadCleaner`, the manager calls `AbortIncompleteUploads(ctx, clusterPrefix, orphanTTL)` (where `orphanTTL` defaults to `--lifecycle-orphan-mpu-ttl=24h`):
  1. Paginates `s3.ListMultipartUploads` under `clusterPrefix` (`KeyMarker` / `UploadIdMarker` until `!IsTruncated`, since S3 caps responses at 1,000 entries per page).
  2. Selects sessions initiated before a fixed sweep cutoff (`sweepStart - olderThan`). Age alone does not establish abandonment. Before enabling a shared-prefix sweep, every writer under that prefix (including backup and compaction if they share it) MUST enforce a maximum total upload lifetime, including retries. The cleanup TTL MUST exceed that lifetime plus a safety margin covering clock skew and in-flight request drain time. Validate this relationship across the shared namespace; if these bounds cannot be enforced for every writer, disable the shared-prefix sweep and report the configuration error. A positive TTL alone is not sufficient protection. Scheduled sweeps MUST NEVER use `olderThan = 0` on a shared prefix; zero is reserved for the exclusively owned, quiesced restart scope above.
  3. Executes `s3.AbortMultipartUpload` per matched `(Key, UploadId)` and verifies cleanup with paginated `s3.ListParts`. A successful abort response alone is insufficient: in-flight part requests can still succeed. With writers stopped or past the enforced lifetime and drain margin, retry abort and verification with bounded backoff until the part list is empty or verification returns `NoSuchUpload`. Treat `NoSuchUpload` idempotently, but do not interpret an abort response as a storage-usage measurement. If verification fails or the cleanup deadline expires, return an error, emit the cleanup error meter, and leave the session eligible for a later sweep. See [AWS abort semantics](https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html).
- **Operator Caveat — Re-Uploading Before the Scheduled Sweep**: Because orphan cleanup runs on a delayed schedule (24-hour TTL by default), **operators must be careful before immediately restarting or re-uploading after a mid-upload crash**. If the interrupted half-uploaded Multipart Upload is large (e.g. a multi-gigabyte columnar block), starting a fresh upload in `auto` mode before the scheduled sweep expires the old session means S3 will hold **both** the abandoned half-uploaded chunks and the new upload concurrently until the next sweep runs—causing temporary storage quota or billing spikes. When reclaiming space before retrying matters, use `--lifecycle-resume-mode=restart`, which attempts cleanup immediately within its exclusively owned replica segment prefix and waits for verified cleanup before uploading. This is not a guarantee of instantaneous reclamation or immediate changes in billing/quota metrics; unavailable S3 or missing permissions can delay recovery.
- **Required IAM Permissions & Bucket Fallback**:
  - Least-privilege lifecycle roles MUST include `s3:ListBucketMultipartUploads` (bucket resource) and `s3:AbortMultipartUpload` and `s3:ListMultipartUploadParts` (object resources).
  - An S3 Bucket Lifecycle Rule (`AbortIncompleteMultipartUpload`) can provide fallback cleanup while the agent is offline. Scope it to managed upload prefixes and choose its age threshold using the same enforced upload-lifetime and safety-margin bounds. One day is suitable only if it exceeds those bounds for every affected writer; otherwise increase it or leave the rule disabled. Bucket lifecycle expiration also uses initiation age, not writer liveness.

#### Cleanup Verification Requirements
Fault-injection tests MUST cover a live upload crossing the age threshold (unsafe lifetime/TTL configurations are rejected), cancellation followed by failed SDK abort, an in-flight part completing during abort, paginated part verification, concurrent sweep `NoSuchUpload`, and denied `ListMultipartUploadParts`. Verify bounded retries and error metrics, and that failed `restart` cleanup preserves its checkpoint and does not begin replacement uploads.

#### Cruise Logging Contract
- **Module & Levels**: `lifecycle.cloud-recovery` (`Info`, `Warn`, `Error`).
- **When**: `Info` fires once per interrupted segment recovery decision (`auto`/`restart`/`halt-and-alert`) and once per scheduled orphan Multipart Upload sweep summary; `Warn`/`Error` fires only when orphaned uploads fail abort/verification or recovery halts. Never logs per inspected checkpoint file or per `ListMultipartUploads` page.
- **What (Required Fields & Bound)**: `op_id`, `group`, `segment`, `mode`, `aborted`, `failed`, `duration`; Docker E2E asserts `1` row per recovery run or sweep cycle (`<= 1,024 B/row`).

### 4. Theoretical Failures & Edge Cases

| Failure Mode / Edge Case | System Impact | Mitigation & Recovery |
| :--- | :--- | :--- |
| **Crash Mid-Write of `cloud_offload_progress.json`** | Local checkpoint file is corrupted with half-written JSON. | **Atomic write with rename**: Checkpoint writes to `cloud_offload_progress.json.tmp` and executes an atomic POSIX rename (`os.Rename`). If corrupted, the manager falls back to `restart` mode for that segment. |
| **S3 Returns `NoSuchUpload` on Abort** | Agent attempts to abort a Multipart Upload that already expired on S3. | Idempotent handling: `NoSuchUpload` errors are treated as successful deletions; execution proceeds without failing. |
| **Missing Multipart Upload Cleanup IAM Permissions (`403 AccessDenied`)** | Scheduled orphan Multipart Upload sweep cannot list or abort dangling uploads. | Non-fatal to segment offloading: logs a structured warning naming `s3:ListBucketMultipartUploads` / `s3:AbortMultipartUpload` / `s3:ListMultipartUploadParts` and increments a cleanup error meter (`pkg/meter`) so operators detect billing leaks early. |
| **Repeated Crash Loop on Same Part** | Persistent poisoned data block causes endless crashes. | Manager tracks crash retry attempts inside `cloud_offload_progress.json` (`retry_count`). After 3 consecutive crash-recovery cycles on the same segment, the manager automatically escalates to `halt-and-alert` to break the crash loop. |
| **Network Loss During Recovery Handshake** | Cannot reach S3 to audit existing completed parts. | Applies AWS SDK v2 full-jitter exponential backoff. If connectivity remains severed past timeout, agent backs off and re-attempts next cycle. |

### 5. Conclusion
Subsystem 3 ensures BanyanDB remains truly hands-off and production-grade. By combining an industry-standard 3-way configurable recovery switch (`auto`, `restart`, `halt-and-alert`) modeled on Thanos, Doris, and Databricks with atomic local checkpoints and background S3 MPU garbage collection, it avoids interactive recovery prompts and provides bounded cleanup attempts with observable failures. Reclamation depends on S3 availability, permissions, and safe upload-lifetime bounds; failed cleanup can retain billable parts until a later successful sweep.

---

## Subsystem 4: Data Node Query Engine & Two-Tier Caching Layer (`banyand/internal/storage`)

### 1. Introduction
The Data Node Query Engine serves time-series telemetry queries against cloud-backed stages directly from S3 without full-segment pre-staging, ensuring sub-millisecond response latency for warm/hot queries and minimal network egress costs for cold data.

### 2. How the Design Actually Works

#### Step 1: Zero-Staging HTTP Range-GET Reader
Data nodes never download multi-gigabyte segment archives to answer queries:
- Readers parse the remote part's `meta.bin` descriptor to identify exact block offsets.
- Readers issue byte-aligned HTTP requests (`s3.GetObjectInput{Range: "bytes=1048576-2097151"}`) to stream only the specific columnar slices (`timestamps.bin`, `fv.bin`) required by the query projection and time filters.
- Eliminates local disk staging overhead and bounds in-flight memory to active query block sizes.

#### Step 2: Native Filter Query Pruning (Network Bandwidth Shield)
For specific ID lookups (e.g. `trace_id = "abcd-1234"` or entity ID queries):
- The query engine fetches the small native filter file first (e.g. `traceID.filter` for traces, or secondary index filters).
- If the filter test returns negative, the part is completely bypassed over the wire.
- Prevents downloading hundreds of megabytes of columnar payloads for parts that do not contain the target series.

#### Bounded In-Memory & Local Disk Caching

All cache pools provide production-ready defaults and are fully configurable via node CLI flags and configuration files, allowing operators to easily scale budgets up or down based on host resources:

##### 1. Partitioned In-Memory Cache (RAM)
To prevent heavy Bloom filters from evicting critical metadata, memory is split into two isolated LRU pools:
- **Metadata Pool (`meta.bin`, `.snp`, `metadata.json`)**: Default `128MB` (`--s3-cache-meta-max-memory=128MB`). Eviction: Isolated LRU.
- **Filter Pool (`traceID.filter`, secondary index filters)**: Default `512MB` (`--s3-cache-bloom-max-memory=512MB`). Eviction: Isolated LRU. Filters never evict metadata.
- *Default Total RAM Footprint*: ~640 MB. Fully configurable.

##### 2. Local Disk Cache (NVMe)
- **Data Block Cache**: Default `10GB` (`--s3-cache-disk-max-size=10GB`, dir: `--s3-cache-dir=/data/s3-cache`). Caches 1 MB–4 MB columnar slices on demand. Eviction: Block-level LRU. 100% ephemeral. Fully configurable.

##### 3. Read Concurrency Limit
- `--s3-max-concurrent-readers=32` (Default: 32). Concurrency semaphore preventing heavy queries from exhausting network sockets or CPU. Fully configurable.

#### Step 4: Cache Invalidation on Remote Compactions (Zero RPC Overhead)
When the background cloud compactor consolidates parts:
- **Versioned Block Keys**: Cache keys are strictly namespaced by immutable part ID:
  `<catalog>/<group>/<seg>/<shard>/<part_id>/<file>/<offset>`
- When remote compaction replaces `part-1` and `part-2` with `part-3`, new queries reading `<epoch+1>.snp` automatically target and cache blocks under `part-3`.
- Blocks belonging to superseded parts stop receiving query hits and are naturally evicted by the LRU queue as new data arrives, requiring zero distributed cache invalidation RPCs.

#### Cruise Logging Contract
- **Module & Levels**: `storage.cloud-query` (`Warn`, `Error` — silent at `Info`).
- **When**: Emits **`0` `Info` logs** during normal Range-GET queries and cache hits/misses. `Warn` fires only on sustained cache eviction pressure (transition/cooldown gated); `Error` fires on corrupt local cache block eviction and S3 self-heal fallback (short-window rate-limited if repeated on the same part).
- **What (Required Fields & Bound)**: `op_id`, `group`, `segment`, `part_id`, `cache_tier`, `err`; Docker E2E normal-query workload asserts `0` `storage.cloud-query` rows (`<= 1,024 B/row` on fault).

### 3. Theoretical Failures & Edge Cases

| Failure Mode / Edge Case | System Impact | Mitigation & Recovery |
| :--- | :--- | :--- |
| **Local Cache Block Corruption** | Corrupt block causes decompression/checksum failure. | Evicts the corrupted block from the cache index immediately; transparently falls back to an S3 Range-GET to stream a clean copy and re-populate the block cache. |
| **S3 503 SlowDown / Throttling During Burst Query** | Query latency spikes due to S3 rate limiting. | Query reader leverages HTTP/2 pooled transports and exponential backoff with full jitter (AWS SDK v2 standard) across pre-warmed connection pools. |
| **High Cache Churn / Thrashing** | Cache capacity exhausted by massive ad-hoc scans. | Block cache isolates index metadata (L1) from data blocks (L2). Large scans pass through a transient streaming buffer rather than blowing out the entire L2 NVMe cache. |
| **Concurrent Remote Compaction Swap** | Reader accesses a part currently being deleted by GC. | Readers pin the active `<epoch>.snp` snapshot for the duration of the query. Compactor delayed GC queue guarantees superseded parts are preserved for a safety window (default: 1 hour). |

### 4. Conclusion
Subsystem 4 delivers cost-efficient, low-latency historical queries against S3. By pairing zero-staging HTTP Range-GETs and Bloom filter pruning with a rebuildable two-tier LRU cache (`FileCache`), it eliminates full-segment downloads while maintaining sub-millisecond query speed on cached blocks.

---

## Subsystem 5: Cross-Replica Compactor (`banyand/storage/compactor`)

### 1. Introduction
The Cross-Replica Compactor is an independent background maintenance engine that merges committed parts across replica namespaces (`shard-<id>/replicas/*/`) for the same logical shard and segment. It preserves BanyanDB's existing native compaction algorithms and query deduplication semantics without introducing new record-level deduplication rules.

### 2. How the Design Actually Works

#### Step 1: Candidate Selection Across Replica Namespaces
The compactor plans merges without downloading raw columnar data:
- Inspects committed parts across `shard-<shard_id>/replicas/<node_id>/` namespaces for the same logical shard and segment.
- Evaluates BanyanDB's native size-tiered merge ratio math (`mergePolicy.getPartsToMerge`) to select compatible parts for consolidation.

#### Step 2: K-Way Merge Sort via Local Scratch Buffer
Once candidate parts are selected:
- The compactor streams selected parts using bounded RAM buffers (4 MB–8 MB) or a dedicated local scratch volume (`--compactor-scratch-dir=/tmp/banyandb-scratch`).
- Executes a K-way sorted merge using BanyanDB's existing catalog-specific compaction algorithms, grouping columnar data into new consolidated parts under `shard-<shard_id>/compacted/parts/part-<new_id>`.
- Regenerates native filters: serializes `traceID.filter` for Trace parts, and merges `primary.bin` alongside columnar files for Measure and Stream parts.
- **Native Merge Semantics**: Described strictly as cross-replica compaction using native merge semantics rather than guaranteeing "one deduplicated copy." Existing algorithms determine which records are retained; consolidating parts does not alter query processing or deduplication behavior.

#### Step 3: Compaction Priority Scoring & Scheduling
The compactor schedules work dynamically based on fragmentation severity:
$$\text{Priority Score} = \frac{\text{Part Count}}{\text{Compaction Level} + 1}$$
- Shards with higher part fragmentation across replicas carry a higher priority score and are placed into the immediate consolidation queue.

#### Step 4: Atomic Manifest Swap & Input Replacement
The compactor commits merged parts with the following invariants:
1. **Input Tracking**: The compactor uploads new consolidated parts under `shard-<shard_id>/compacted/parts/` and publishes a manifest identifying exactly which input snapshots or parts it replaces.
2. **Atomic Manifest Swap via `CURRENT`**: Atomically updates `shard-<shard_id>/manifests/CURRENT` via conditional CAS (`If-Match: ETag`), pointing to the newly generated manifest.
3. **Preserve Concurrent Uploads**: New uploads committed while compaction runs are untouched. For example, compacting parts from replicas A and B while replica C finishes an offload leaves `merged(A, B) + C` fully visible to query readers.
4. **Competing Compactors**: If multiple compactor instances run concurrently on the same shard, the winner's CAS succeeds on `manifests/CURRENT`. Competing losers receive `412 Precondition Failed`, abort cleanly, purge scratch data, and re-read the updated manifest on their next cycle.

#### Step 5: Delayed Garbage Collection Queue
To prevent active queries reading superseded parts from encountering 404 errors:
- Superseded input parts from replica folders are not deleted immediately.
- The compactor enqueues superseded part keys into a delayed deletion queue (default: 1 hour).
- Once the safety window elapses, a background worker issues batch `DeleteObjects` to retire the replaced input parts safely.

#### Cruise Logging Contract
- **Module & Levels**: `compactor.cloud` (`Info`, `Warn`, `Error`).
- **When**: `Info` fires **once per shard compaction commit** and **once per delayed GC retirement batch** — never per merged part, K-way block, or deleted object. `Warn`/`Error` fires only on CAS manifest conflict retries exceeding threshold or sustained compaction/GC failure.
- **What (Required Fields & Bound)**: `op_id`, `group`, `segment`, `shard_id`, `parts_in`, `parts_out`, `bytes`, `retired`, `duration`; Docker E2E asserts `1` `Info` row per compaction commit regardless of input part count (`<= 1,024 B/row`).

### 3. Theoretical Failures & Edge Cases

| Failure Mode / Edge Case | System Impact | Mitigation & Recovery |
| :--- | :--- | :--- |
| **Compactor Crash Mid-Merge** | Staged merged part in S3; local scratch files. | **Zero reader corruption**: Active manifests still reference original replica source parts. On restart, compactor purges local scratch files and GC sweeps unreferenced remote parts. |
| **Scratch Disk Space Exhaustion** | Merge worker runs out of local scratch capacity. | Scratch volume is monitored by low-watermark safety checks. If disk utilization crosses 80%, compaction throttles or aborts cleanly without data loss. |
| **Dangling Old Parts After Manifest Swap** | Superseded parts remain in S3 indefinitely if GC crashes. | Background GC periodically scans S3 prefixes for part IDs not referenced in the latest active manifests and sweeps them after the safety TTL. |
| **Concurrent Compaction and Replica Offload** | Compactor merges while a replica uploads new data. | Reader manifest combines compacted parts with uncompacted replica parts (`merged(A, B) + C`); neither upload nor compaction blocks the other. |

### 4. Conclusion
Subsystem 5 maintains long-term S3 query efficiency through cross-replica compaction using native merge semantics. Through independent background workers, atomic manifest swapping, and delayed garbage collection, it bounds HTTP Range-GET amplification while guaranteeing complete reader and replica isolation.

---

## Subsystem 6: Pluggable Remote Storage Driver (`pkg/fs/remote/aws`)

### 1. Introduction
The Pluggable Remote Storage Driver provides a resilient, unified object storage client layer built on the official AWS SDK for Go v2. It abstracts cloud object operations across AWS S3, MinIO, Ceph, and Google Cloud Storage (S3-compatible mode). Rather than creating a separate client or exposing low-level multipart primitives to higher layers, it encapsulates the dual upload strategy within `s3FS.Upload()` and enhances the existing driver shared across both Backup and Lifecycle Offloading.

### 2. How the Design Actually Works

#### Step 1: Mapping to Existing Implementation & Config Extensions
The driver directly builds on BanyanDB's existing `type s3FS struct` in `pkg/fs/remote/aws/s3.go` and `config.S3Config`:
- **Existing Client Reuse**: Retains the AWS SDK v2 client initialization (`s3.NewFromConfig`), credentials resolution, bucket mapping, and storage class configuration.
- **Operational Configuration Extensions**: Extends `config.S3Config` with missing enterprise fields:
  ```go
  type S3Config struct {
      // ... existing fields ...
      Endpoint     string `json:"endpoint,omitempty"`
      UsePathStyle bool   `json:"use_path_style,omitempty"`
  }
  ```
  Exposed via CLI flags `--s3-endpoint` and `--s3-use-path-style=true`. Enables seamless compatibility with MinIO, Ceph Object Gateway, and Cloudflare R2 without custom forks.

#### Step 2: Encapsulated Dual-Strategy Uploader (`s3FS.Upload`)
Instead of exposing granular MPU primitives (`CreateMultipart`, `UploadPart`, etc.) to callers, `s3FS.Upload()` internally encapsulates the dual upload strategy using the official AWS SDK v2 manager (`github.com/aws/aws-sdk-go-v2/feature/s3/manager`):
- **Unified Caller Contract**: Callers (`banyand/backup` and `banyand/backup/lifecycle`) strictly invoke `fs.Upload(ctx, remotePath, reader)`. Callers do not manage upload IDs, part numbers, or chunk buffers.
- **Driver-Internal Decision Engine**:
  ```go
  func (s *s3FS) Upload(ctx context.Context, path string, data io.Reader) error {
      key := s.getFullPath(path)
      uploader := manager.NewUploader(s.client, func(u *manager.Uploader) {
          u.PartSize = 8 * 1024 * 1024 // 8 MB chunks
          u.Concurrency = 4            // Bounded concurrency (prevents memory exhaustion)
      })

      _, err := uploader.Upload(ctx, &s3.PutObjectInput{
          Bucket:            aws.String(s.bucket),
          Key:               aws.String(key),
          Body:              data,
          ChecksumAlgorithm: s.checksumAlgorithm,
          StorageClass:      s.storageClass,
      })
      return err
  }
  ```
- **Transparent Execution**:
  - Files < 16 MB: The uploader automatically executes a single, fast `PutObject` call in memory.
  - Files ≥ 16 MB: The uploader automatically initiates a Multipart Upload, streaming 8 MB chunks concurrently with bounded memory buffers (`PartSize: 8MB`, `Concurrency: 4`, `LeavePartsOnError: false`), attempting best-effort abort on in-process errors or context cancellation; scheduled cleanup handles failed aborts as described in Subsystem 3.

#### Step 3: Capability Sub-Interface Extensions on `remote.FS`
To keep `remote.FS` minimal while supporting verification, query Range-GETs, and post-crash orphan Multipart Upload cleanup, targeted optional capability sub-interfaces are introduced:
```go
// StatFS provides metadata inspection for pre-pruning integrity audits.
type StatFS interface {
    remote.FS
    Stat(ctx context.Context, path string) (ObjectInfo, error)
}

// RangeReaderFS provides byte-slice streaming for zero-staging query execution.
type RangeReaderFS interface {
    remote.FS
    DownloadRange(ctx context.Context, path string, offset, length int64) (io.ReadCloser, error)
}

// IncompleteUploadCleaner reaps abandoned Multipart Uploads under a prefix without
// exposing backend-specific upload_id tokens to callers. Positive ages require
// enforced writer lifetime bounds; zero requires an exclusively owned, quiesced
// prefix. Return an error if abort or bounded reclamation verification fails.
type IncompleteUploadCleaner interface {
    AbortIncompleteUploads(ctx context.Context, prefix string, olderThan time.Duration) error
}
```
- **`StatFS` Implementation**: Implemented in `s3FS` via `s3.HeadObjectInput`. Enables the lifecycle offloader to verify remote byte size against local NVMe files before executing safe pruning (`os.RemoveAll`).
- **`RangeReaderFS` Implementation**: Implemented in `s3FS` via `s3.GetObjectInput{Range: aws.String(fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))}`. Enables the query engine to stream columnar blocks without full segment staging.
- **`IncompleteUploadCleaner` Implementation**: Implemented only by backends that retain uncommitted Multipart Uploads indefinitely (`s3FS`, via paginated `s3.ListMultipartUploads`, `s3.AbortMultipartUpload`, and bounded `s3.ListParts` verification/retry, with `NoSuchUpload` handled idempotently). Non-S3 backends (`local`, `gcp`, `azure`) omit it rather than implementing no-op stubs.
- **`MultipartFS` Omission**: Explicitly omitted from caller interfaces because normal Multipart Upload lifecycle management (`CreateMultipart`, `UploadPart`, `CompleteMultipart`) stays fully encapsulated within `s3FS.Upload()`.

#### Step 4: Backup Subsystem Integration & 5 GiB Cap Elimination
BanyanDB's existing backup command (`banyand/backup/backup.go`) calls `fs.Upload()` to archive segment and snapshot data. By upgrading `s3FS.Upload()` with the encapsulated uploader:
- **5 GiB Hard Limit Eliminated**: Fixes the S3 `EntityTooLarge` crash when backing up large shard SST files > 5 GiB.
- **Zero Caller Refactoring**: `banyand/backup` code requires zero changes to support multipart uploads; it transparently inherits MPU capabilities through `fs.Upload()`.
- **MinIO/Ceph Backups Unlocked**: Backups can now target custom S3-compatible endpoints via the new `--s3-endpoint` and `--s3-use-path-style` configuration.
- **Completeness Verification**: Backup verification can leverage `StatFS` to ensure uploaded archive files are intact in S3 before marking a backup run complete.

#### Step 5: HTTP/2 Transport & Connection Pooling
To eliminate handshake latency during high-frequency Range-GET queries:
- Configures pre-warmed HTTP/2 persistent connection pools.
- Uses persistent TCP keep-alive probes to maintain warm connections to S3 endpoints, slashing round-trip TLS negotiation overhead.

#### Step 6: Full-Jitter Exponential Backoff & Non-Retryable Quota Classification
To handle S3 `503 SlowDown` throttling during high-throughput migration bursts:
$$\text{Sleep} = \text{random}(0, \min(\text{MaxBackoff}, \text{Base} \times 2^{\text{attempt}}))$$
- Full jitter prevents synchronized thundering herd retries across data nodes.
- **Non-Retryable Capacity Errors**: Storage-exhaustion responses (`QuotaExceeded`, HTTP `507 Insufficient Storage`, and MinIO bucket-quota/disk-full rejections) are explicitly classified as non-retryable (`IsErrorRetryable` $\to$ `false`) so the driver fails fast without burning `--s3-max-retries` or amplifying load.

#### Progressive Backend Compatibility

To support private clouds and hybrid environments alongside AWS S3, the driver provides standard compatibility flags (`--s3-endpoint` and `--s3-use-path-style=true`).

Backend-specific compatibility and quirks (AWS S3, MinIO, Ceph, Cloudflare R2) mature iteratively during subsystem implementation, with MinIO serving as the baseline target in CI.

#### Cruise Logging Contract
- **Module & Levels**: `remote.s3` (`Warn`, `Error` — silent at `Info`).
- **When**: Emits **`0` logs** on normal `Upload`, `UploadIfNotExists`, `Stat`, `Download`, `List`, `Delete`, and expected client rejections (`404`, `412`). `Error` (`507` / `QuotaExceeded`) and `Warn` (`429` / `503` throttling) fire strictly on `healthy -> degraded` transition under `rateLimitMu` and re-arm only on `err == nil`.
- **What (Required Fields & Bound)**: `target`, `operation`, `status_code`, `err`; E2E asserts `0` rows on happy path and `<= 1` row per fault episode (`<= 1,024 B/row`).

### 3. Theoretical Failures & Edge Cases

| Failure Mode / Edge Case | System Impact | Mitigation & Recovery |
| :--- | :--- | :--- |
| **S3 503 SlowDown / Rate Limiting** | Spike in request latency during heavy traffic. | Handled automatically via SDK v2 standard retry policy with full jitter and configurable max retry limits (`--s3-max-retries=5`). |
| **S3 Quota Exceeded / Storage Full (`QuotaExceeded`, `507`)** | Remote bucket quota or storage volume exhausted. | Classified as **non-retryable** (`IsErrorRetryable` $\to$ `false`); fails immediately so the offloader can trip its cooldown circuit breaker without retry storms. |
| **Stale TCP Connection Resets** | Premature connection close by remote load balancer. | Connection pool sets aggressive idle connection timeouts (`IdleConnTimeout: 90s`) and active keep-alive probes. |

### 4. Conclusion
Subsystem 6 establishes a resilient, production-hardened network layer for all cloud operations in BanyanDB, ensuring maximum throughput, zero connection leaks, and seamless compatibility across AWS S3, MinIO, and Ceph.

---

## Subsystem 7: Remote Schema Mirroring & Disaster Recovery (`banyand/metadata`, `bydbctl`)

### 1. Introduction
The Remote Schema Mirroring & Disaster Recovery subsystem guarantees that S3 remains 100% self-describing and recoverable if an entire cluster (all data nodes and native metadata stores) is lost. By mirroring group and resource schemas directly to S3 alongside telemetry segments, a brand-new, empty BanyanDB cluster can reconstruct its native `banyand/metadata` catalog from S3 and immediately resume serving historical queries.

### 2. How the Design Actually Works

#### 1. Immutable Remote Schema Snapshots (`schemas/rev-<revision>.json`)
The source of truth in disaster scenarios is the set of immutable versioned schemas under:
`s3://<bucket>/<prefix>/<catalog>/<group>/schemas/rev-<revision>.json`

- **Versioned Immutability**: Schemas are stored as write-once revision files. Delayed old writers cannot overwrite newer schemas because each revision carries a unique monotonic revision number.
- **Manifest Binding**: Each shard snapshot manifest (`.snp`) explicitly embeds its required `"schema_revision": <revision>`, ensuring readers always decode parts using the exact schema revision that produced them.
- **Latest Pointer (CAS with `If-Match`)**: An authoritative `schemas/latest.json` pointer references the newest active revision. Initial creation uses `If-None-Match: "*"`. Subsequent revision updates use **`If-Match: <current_etag>`** (Compare-And-Swap), checking that the incoming revision strictly increases (`revision_new > revision_current`) and re-reading/reconciling on conflict, preventing stale overwrites.
- **When it is written**:
  1. **At Schema Creation/Update**: Triggered whenever an operator applies changes via `bydbctl`.
  2. **Pre-Manifest Sync**: The offload agent confirms `schemas/rev-<revision>.json` is durable in S3 before committing each segment's `.snp` manifest.
- **Payload**: Contains the complete native Protobuf dependency set:
  - `commonv1.Group`: Base namespaces, segment interval, TTL, and lifecycle stages.
  - `databasev1.IndexRule`: Secondary and inverted index configurations.
  - `databasev1.Measure` / `databasev1.Stream` / `databasev1.Trace`: Columnar tag families, fields, and codecs across all three catalogs.
  - `databasev1.IndexRuleBinding`: Ties index rules to target subjects.

#### 2. The Disaster Recovery Workflow (Total Loss Scenario)
When local infrastructure is destroyed and a fresh cluster is booted with a blank local metadata store:

1. **Bootstrap Command**:
   The operator points `bydbctl` to the surviving S3 bucket:
   ```bash
   bydbctl restore from-remote \
     --provider=s3 \
     --target=<bucket> \
     --prefix=<prefix>
   ```
2. **Dependency-Ordered Catalog Restoration**:
   `bydbctl` imports metadata into the new native `banyand/metadata` registry in strict dependency order:
   - **Step 1: Groups (`commonv1.Group`)** $\to$ Registers namespaces first.
   - **Step 2: Index Rules (`databasev1.IndexRule`)** $\to$ Defines index specs before bindings.
   - **Step 3: Resources (`Measure`, `Stream`, `Trace`)** $\to$ Registers all data schemas.
   - **Step 4: Index Rule Bindings (`databasev1.IndexRuleBinding`)** $\to$ Binds rules to subjects.
3. **Remote Segment Discovery**:
   - The query engine scans shard snapshot manifests (`manifests/<epoch>.snp`) in S3.
   - Historical queries across measures, streams, and traces become operational immediately via HTTP Range-GETs without downloading or re-ingesting raw data.

#### Cruise Logging Contract
- **Modules & Levels**: `cloud.schema-mirror` (`Info`, `Error`), `bydbctl.restore` (`Info`, `Error`).
- **When**: `Info` fires once per immutable `schemas/rev-<revision>.json` mirror commit and once per `bydbctl` DR catalog restore completion — never per individual group/measure/stream resource inside the snapshot. `Error` fires on mirror failure or corrupted/unrecoverable schema revision fallback.
- **What (Required Fields & Bound)**: `op_id`, `group`, `revision`, `resources`, `duration`, and `err` (on failure); Docker E2E asserts `1` row per revision commit or restore run (`<= 1,024 B/row`).

### 3. Theoretical Failures & Edge Cases

| Failure Mode / Edge Case | System Impact | Mitigation & Recovery |
| :--- | :--- | :--- |
| **Schema Update During Network Outage** | Schema saved locally in `banyand/metadata` but failed to mirror to S3. | The offloader checks `schemas/rev-<revision>.json` before segment manifest publication, uploading the immutable revision file if missing. |
| **Concurrent Schema Modifications** | Race condition between multiple operators. | Immutable revision files (`schemas/rev-<revision>.json`) are write-once (`If-None-Match: "*"`). The `schemas/latest.json` pointer advances via CAS (`If-Match: <etag>`), rejecting stale lower revisions and re-reading on conflict. |
| **Corrupted Schema in S3** | JSON payload fails protobuf deserialization during recovery. | Writes to S3 enforce CRC32C checksums. Revisions are immutable; if `latest.json` is corrupted, recovery falls back to the highest valid `schemas/rev-<revision>.json`. |

### 4. Conclusion
Subsystem 7 eliminates external metadata dependencies during catastrophic failures. By persisting self-describing immutable schema snapshots alongside segment data in S3 and providing a single-command restore flow via `bydbctl`, BanyanDB guarantees zero data or metadata loss **for all offloaded lifecycle stages** after total hardware destruction (active hot-tier data remaining on local nodes continues to be protected by native local replica policies).

---

## Operational Self-Logging (Cruise Mode)

### 1. Native Log Integration & Scope
All seven S3 subsystems emit structured operational logs through `pkg/logger` under dedicated child modules (for example, `lifecycle.cloud-offload`). BanyanDB already routes every `pkg/logger` event into the `_monitoring_log` stream group when an operator enables `--logging-native-enabled`. The native log sink serializes custom key-value fields into the `data.fields` binary tag, so new S3 fields need no schema migration. Standalone, data, liaison, and lifecycle roles already run this native log pipeline. When Subsystem 5 runs as a separate compactor process, it attaches a `logging.NewProducer` unit that mirrors the lifecycle agent.

### 2. Cruise Policy, Runtime Guardrails & Quantified Buffer Bounds
Cruise mode is the default `Info` level for S3 subsystems and obeys four hard invariants:
1. **Coarse-Unit `Info` Only (`O(1)` Scale Invariance)**: Each subsystem emits at most one summary `Info` record per coarse unit of work (one offloaded segment, one committed shard compaction, one schema revision mirror), never per file, part, block, or Range-GET request.
2. **Per-Record Size Ceiling (`<= 1,024 B`)**: Every serialized native log line averages `<= 1,024 B` (no raw stack traces, full manifests, or object listings), guaranteeing `8,192` events always fit inside the `8 MiB` native log buffer and satisfying Principle 4.
3. **Transition-Only Alerts + Short-Window Fallback (No 24h Blackouts)**: `Warn` and `Error` records fire on state transitions (`healthy -> degraded`) and re-arm only after recovery (`degraded -> healthy`), never per request or retry. Any high-frequency fallback path uses a short-window (`1s`–`60s`) per-`(module, level, message)` burst sampler with a `"suppressed N"` count — never a 24-hour global quota cutoff that would blind operators to later failures.
4. **Correlation (`op_id`)**: Every coarse-unit summary carries an `op_id` correlation field so future detail tools can group related records.

### 3. Docker E2E Cruise Audit Gate (`check-cruise-logs.sh`)
Unit tests cannot prove cruise compliance across an active ingest/offload/query/compaction pipeline. The full S3 Docker Compose E2E suite (matching `test/e2e-v2/cases/nativelog-producers/`) runs with `--logging-native-enabled` and enforces a post-workflow audit querying `POST /api/v1/stream/data` on `_monitoring_log` and scraping `/metrics` across all containers (`liaison`, `data`, `lifecycle`, `compactor`):
- **Zero-Drop & Byte Budget**: `banyandb_logging_native_log_written_total > 0` where expected, native drop/overflow counters equal `0`, every S3-module row is `<= 1,024 B`, and `rows_per_cycle * cycles_per_24h <= 8,192` (`<= 8 MiB` daily extrapolated budget).
- **Scale-Invariance Check (`N=1` vs `N=M`)**: Offloads and compacts both a small segment (few files/parts) and a large multipart segment (`>= 16 MiB`, many files/parts); asserts `Info` row counts per segment/shard remain identical (`1` per coarse unit), while `remote.s3` and `storage.cloud-query` stay at `0` `Info` rows.
- **Fault-Burst Transition Check**: Sustains repeated `507` / `503` proxy faults across multiple cycles and verifies `<= 1` `Error`/`Warn` row per outage episode per process until recovery.
- **Schema Check**: Validates every emitted `data.fields` payload against the Per-Subsystem Cruise Log Matrix below.

### 4. Per-Subsystem Cruise Log Matrix

| Subsystem | Logger Module | Level | Event | Structured Fields |
| :--- | :--- | :--- | :--- | :--- |
| **Sub 1 (Schema, Index & Probe)** | `cloud.index`, `cloud.probe` | `Info`, `Error` | Index rebuild or sync failure, preflight probe pass or failure | `op_id`, `group`, `provider`, `target`, `duration`, `err` |
| **Sub 2 (Cloud Offload Agent)** | `lifecycle.cloud-offload` | `Info`, `Warn`, `Error` | Segment offload summary, disk watermark transition, quota/throttle/low-speed/SLA alert | `op_id`, `group`, `catalog`, `segment`, `shards`, `parts_in`, `parts_out`, `files`, `bytes`, `duration`, `pruned` |
| **Sub 3 (Crash Recovery & Orphan Cleanup)** | `lifecycle.cloud-recovery` | `Info`, `Warn`, `Error` | Interrupted session recovery result, scheduled Multipart Upload cleanup summary | `op_id`, `group`, `segment`, `mode`, `aborted`, `failed`, `duration` |
| **Sub 4 (Query Engine & Cache)** | `storage.cloud-query` | `Warn`, `Error` | Corrupt cache block eviction and self-heal, sustained cache eviction pressure | `op_id`, `group`, `segment`, `part_id`, `cache_tier`, `err` |
| **Sub 5 (Cross-Replica Compactor)** | `compactor.cloud` | `Info`, `Warn`, `Error` | Shard compaction commit summary, delayed garbage collection batch retirement | `op_id`, `group`, `segment`, `shard_id`, `parts_in`, `parts_out`, `bytes`, `retired`, `duration` |
| **Sub 6 (Remote Storage Driver)** | `remote.s3` | `Warn`, `Error` | Non-retryable quota or `507` rejection, rate-limit alert (silent on normal requests) | `target`, `operation`, `status_code`, `err` |
| **Sub 7 (Schema Mirror & Disaster Recovery)** | `cloud.schema-mirror`, `bydbctl.restore` | `Info`, `Error` | Schema revision mirror commit, Disaster Recovery catalog restore summary | `op_id`, `group`, `revision`, `resources`, `duration`, `err` |

### 5. Operator Control
Operators adjust console and `_monitoring_log` levels per module through the existing `--logging-modules` / `--logging-levels` and `--logging-native-modules` / `--logging-native-levels` flags. S3 subsystems add zero new logging flags.

---

## Existing Core Behavior vs. New S3 Work Matrix

| Subsystem / Area | **Existing BanyanDB Core (Untouched)** | **New S3 Cloud Work (To Implement)** |
| :--- | :--- | :--- |
| **Storage & LSM Engine** | Native LSM tree, `mergePolicy.getPartsToMerge` (size ratio math), local `.snp` snapshot parser, SST columnar format (`.bin`). | S3 HTTP Range-GET reader, S3 two-tier local block cache (`FileCache`), remote multipart streaming. |
| **Trace Subsystem** | `Trace Fragment Guard` execution logic (`docs/.../trace-fragment-sampling-guard.md`), span grouping by `trace_id`. | S3 Bloom filter upload persistence, remote Bloom filter fetching for unselected candidate parts, merged output Bloom serialization. |
| **Lifecycle & Offloading** | In-memory MemTable flusher, local segment timestamp boundary rotation, TTL calculation. | S3 Lifecycle Agent offloader (`banyand/backup/lifecycle`), S3 CRC32C checksum auditor, local NVMe pruning gate (`StatFS`), file-level `cloud_offload_progress.json` resume. |
| **Compactor** | Local single-shard merger, sorted K-way iterator (`mergeParts` $\to$ `mergeBlocks`). | Remote S3 Compactor daemon, atomic S3 `.snp` manifest swapping, delayed GC queue. |
| **Cluster Metadata** | Native metadata schema repository (`banyand/metadata`), node discovery, group catalog tracking. | Protobuf extensions (`CloudStorage` sub-message on `LifecycleStage`), `cloud_groups_index.json` local index. |
| **Remote Driver (`pkg/fs/remote/aws`)** | Basic `s3FS` with single `PutObject`, AWS default config. | Encapsulated dual-strategy `s3FS.Upload()` (`manager.Uploader`), `StatFS` (`s3.HeadObject`), `RangeReaderFS` (`s3.GetObjectInput{Range}`), `IncompleteUploadCleaner` (`ListMultipartUploads` + `AbortMultipartUpload`), `Endpoint` & `UsePathStyle` config for MinIO/Ceph. |
| **Backup Subsystem (`banyand/backup`)** | Snapshot exporter using `remote.FS.Upload()`, 5 GiB S3 cap. | Transparently inherits encapsulated multipart upload (zero 5 GiB cap), custom S3 endpoints, and `Stat()` archive verification. |
| **Disaster Recovery (`banyand/metadata`, `bydbctl`)** | Manual cluster re-creation, node-local metadata. | Automated remote schema mirroring (`schemas/rev-<rev>.json` + CAS `latest.json`), `bydbctl restore from-remote` zero-state bootstrap from S3. |
| **Self-Logging (`banyand/observability/logging`, `pkg/logger`)** | Native log sink into `_monitoring_log`, per-module level flags, `lifecycle` native log producer. | Dedicated S3 child modules, cruise `Info` summaries with `op_id`, `logging.NewProducer` for standalone Subsystem 5 compactor. |

---

## Failure Recovery Matrix

| Failure Mode | Impact | Recovery Action |
| :--- | :--- | :--- |
| **Lifecycle Agent crash mid-upload** | Orphaned chunks in S3; incomplete local state. | Agent reads local `cloud_offload_progress.json` and recovers per `--lifecycle-resume-mode`: `auto` re-uploads missing files while the scheduled 24-hour Multipart Upload sweep reaps dangling sessions later; `restart` immediately calls `IncompleteUploadCleaner` scoped to that node's replica prefix before re-uploading. |
| **Crash before swapping `CURRENT`** | Unreferenced parts in S3. | Fail-safe: Data nodes never see uncommitted parts because active `CURRENT` pointer was not swapped. Background GC sweeps orphaned prefixes. |
| **Compactor crash mid-merge** | Staged merged part in S3; local scratch files. | Zero corruption: Active `.snp` still references old parts. New compactor clears scratch disk and deletes unreferenced parts. |
| **S3 503 SlowDown / Throttling** | Request latency spike. | S3 client applies exponential backoff with full jitter (AWS SDK v2 standard) with pooled HTTP/2 transports. |
| **S3 Quota Exceeded / Storage Full (`QuotaExceeded`, `507`)** | Bucket quota or remote disk full; uploads cannot succeed. | Driver treats error as **non-retryable** (zero retries); offloader aborts active Multipart Upload, retains local segments, trips a cooldown circuit breaker, and lets `<20%` / `<5%` local-disk watermarks backpressure compaction and ingest. |
| **Local Cache Corruption** | Cache read checksum failure. | Evict corrupt block from cache index; transparently fall back to S3 Range-GET and re-populate block cache. |
| **Total Loss (Nodes + Metadata Dead)** | Cluster destroyed; only S3 storage survives. | Run `bydbctl restore from-remote` to re-import immutable schemas (`schemas/rev-<rev>.json`) into fresh native `banyand/metadata` and query remote segments immediately. |

---

## E2E Test Suite (In-Progress)

A dedicated automated E2E test suite (gRPC metadata + MinIO-backed data/storage tests) is developed simultaneously alongside subsystem implementation to validate failure boundaries, tune thresholds, and confirm production defaults:

1. **Group Cloud Storage Guardrails & Preflight Canary Probe (gRPC, `I-0`/`I-1`, Implemented in `banyand/liaison/grpc/registry_test.go`)**: Live `GroupRegistryService` round-trip verifying `Create` persists `CloudStorage`, `Update` rejects `cloud_storage.target` and `cloud_storage.prefix` mutations, mutable field updates (`identity`, `verify_on_save`) succeed against an in-process STS + S3 server, and `AccessDenied`/`NoSuchBucket` failures reject `Create` without persisting the group.
2. **Cloud Index Sync & Recovery (MinIO, `I-2`, Pending)**: Verify `cloud_groups_index.json` updates atomically on cloud group create/update/delete and rebuilds cleanly from `GroupRegistry` on node startup when deleted, corrupted, or stale.
3. **Independent Uploads from Divergent Replicas**: Multiple replicas holding divergent local data (e.g. `{A, B, D}` on node 1 vs `{A, C, D}` on node 2) independently upload to `shard-<id>/replicas/<node_id>/` and safely prune local files upon remote durability confirmation.
4. **Node Restart under Same Node ID**: Interrupted upload recovers using `cloud_offload_progress.json` and resumes into the same replica namespace without duplicating or corrupting parts.
5. **Concurrent Uploads and Compaction**: Background compactor merges replica parts A and B while replica C concurrently offloads; verify query reader sees `merged(A, B) + C`.
6. **Competing Compactors**: Multiple compactor instances competing on the same shard; verify atomic manifest swap allows only one winner while the loser aborts cleanly and reconciles.
7. **Interrupted Publication & Safe Retirement**: Crash before manifest swap leaves source parts uncorrupted; superseded input parts are safely retired only after the 1-hour reader safety window.
8. **Disaster Recovery**: Verify end-to-end cluster restoration and queryability from S3 across Measure, Stream, and Trace catalogs with active IndexRuleBindings.
9. **Cache Exhaustion & Backpressure**: Saturate In-Memory and Local Disk caches to verify isolated LRU eviction under memory pressure with zero OOM panics.

---

## Master Plan Summary

This proposal establishes S3 as an immutable, pluggable storage tier for BanyanDB, operating strictly on defined lifecycle stages without external consensus daemons. All metadata and stage definitions remain 100% within BanyanDB's native schema repository (`banyand/metadata`) and node-local configurations, ensuring zero credential leaks, seamless query Range-GET execution, and resilient crash recovery across all cloud operations.

All default values in this proposal are experimental and subject to change in the future based on E2E tests and community feedback.
