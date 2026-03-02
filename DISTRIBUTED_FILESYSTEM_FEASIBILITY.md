# Feasibility Assessment: Rearchitecting OpenSearch for a Distributed Filesystem

## Executive Summary

**The good news: OpenSearch is already ~60% of the way there.** The codebase has a mature "Remote Store" feature (production since v2.3.0) that disaggregates segment storage to blob stores like S3. The remaining gap is moving from an **async-upload-to-object-store model** to a **true distributed filesystem** (like Colossus) where compute and storage are fully independent and shards can be reassigned without data movement.

**Difficulty rating: 6/10 for the object-store approach (already underway), 9/10 for a true Colossus-like POSIX filesystem.**

---

## 1. Current Architecture: How Storage Works Today

### 1.1 The Storage Stack

```
IndexShard (orchestrates shard lifecycle)
    │
    ├── Engine (InternalEngine / NRTReplicationEngine)
    │       │
    │       └── Lucene IndexWriter
    │               │
    │               └── store.directory()  ←── All I/O funnels through here
    │
    └── Store (manages lifecycle, corruption detection, checksums)
            │
            ├── StoreDirectory (FilterDirectory - tracks transfers, logs deletes)
            │       │
            │       └── ByteSizeCachingDirectory (caches size with TTL)
            │               │
            │               └── Filesystem Directory:
            │                       ├── MMapDirectory (memory-mapped, fast)
            │                       ├── NIOFSDirectory (portable)
            │                       └── HybridDirectory (smart routing)
            │
            └── ShardPath
                    ├── /data/indices/{index_uuid}/{shard_id}/index/     (segments)
                    └── /data/indices/{index_uuid}/{shard_id}/translog/  (write-ahead log)
```

**Key insight**: Lucene's `Directory` abstraction is the critical interface. Everything above it (Engine, Store, IndexShard) talks to the filesystem through `Directory.openInput()`, `Directory.createOutput()`, `Directory.listAll()`, etc. This abstraction is your leverage point.

### 1.2 The Pain Point You Identified

When you scale up/down or a node fails:
1. **Shard allocation** decides where shards should live (`BalancedShardsAllocator`)
2. **Peer recovery** copies all segment files node-to-node over the network
3. This involves: listing files → comparing checksums → streaming missing files → replaying translog

This is slow and expensive. For a 100GB shard, recovery can take minutes to hours.

### 1.3 What Already Exists: Remote Store (The Foundation)

OpenSearch already has a substantial disaggregated storage layer:

| Component | Location | Purpose |
|-----------|----------|---------|
| `RemoteDirectory` | `index/store/RemoteDirectory.java` | Lucene Directory backed by `BlobContainer` (S3, GCS, etc.) |
| `RemoteSegmentStoreDirectory` | `index/store/RemoteSegmentStoreDirectory.java` | Manages segment upload/download with versioning (UUID suffixes) |
| `CompositeDirectory` | `index/store/CompositeDirectory.java` | **Hybrid local+remote**: reads from local cache, falls back to remote |
| `FileCache` | `index/store/remote/filecache/FileCache.java` | LRU cache with ref-counting, pinning, block-level access |
| `TransferManager` | `index/store/remote/utils/TransferManager.java` | On-demand block fetching from blob store to local cache |
| `RemoteFsTranslog` | `index/translog/RemoteFsTranslog.java` | Translog backed by remote blob store |
| `RemoteStoreReplicationSource` | `indices/replication/RemoteStoreReplicationSource.java` | Replicas pull segments from remote store (no peer-to-peer) |
| `OnDemandBlockSnapshotIndexInput` | `index/store/remote/file/` | Block-level (8MB) on-demand reading from remote |
| `RemoteStoreLockManager` | `index/store/lockmanager/` | Distributed locking for concurrent upload coordination |

**The `CompositeDirectory` is particularly important** — it's an experimental API that wraps both a local `FSDirectory` and a `RemoteSegmentStoreDirectory`, transparently routing reads to local cache or remote:

```java
// From CompositeDirectory.openInput():
// 1. Check local FileCache → return cached IndexInput
// 2. If not cached → fetch blocks on-demand from RemoteSegmentStoreDirectory
// 3. Cache fetched blocks locally for future reads
```

### 1.4 Plugin Architecture for Storage

The `IndexStorePlugin` interface provides clean extension points:

```java
interface DirectoryFactory {
    Directory newDirectory(IndexSettings indexSettings, ShardPath shardPath);
}

interface CompositeDirectoryFactory {
    Directory newDirectory(IndexSettings, ShardPath, DirectoryFactory localDir,
                          Directory remoteDir, FileCache, ThreadPool);
}

interface StoreFactory {
    Store newStore(ShardId, IndexSettings, Directory, ShardLock, OnClose, ShardPath);
}
```

This means you can plug in a custom distributed filesystem Directory **without modifying core OpenSearch code**.

---

## 2. The Colossus Model vs. What Exists

### 2.1 Google Colossus Architecture (for reference)

- **Distributed POSIX-like filesystem**: Files appear as regular paths but are distributed across thousands of machines
- **Single namespace**: All clients see the same filesystem
- **Strong consistency**: File locks, atomic renames
- **High throughput**: Optimized for large sequential reads/writes (ideal for Lucene segments)
- **Metadata separated from data**: Metadata server (Bigtable-based) + data server (chunk servers)
- **Zero-copy ownership transfer**: Reassigning a file = updating metadata, not moving bytes

### 2.2 How OpenSearch Remote Store Compares

| Capability | Colossus | OpenSearch Remote Store |
|-----------|----------|----------------------|
| Disaggregated storage | Full — compute knows nothing about storage topology | Partial — segments uploaded async, local still primary |
| Read path | Direct random read from DFS | Block-level fetch from S3 → local cache → serve |
| Write path | Direct write to DFS | Write locally → async upload to blob store |
| Consistency | Strong (distributed locks, atomic metadata) | Eventual (metadata refresh from blob store) |
| Ownership transfer | Metadata update only | Still requires local cache warmup |
| POSIX semantics | Yes (open, seek, read, write, close) | No — blob store API (put/get/list) |
| Random access latency | ~1ms (colocation, RDMA) | ~10-100ms (S3/GCS first-byte latency) |
| Sequential throughput | Very high (parallel chunk reads) | Good (multi-stream blob reads) |

**The fundamental gap**: S3/GCS are object stores, not filesystems. They lack:
- Low-latency random reads (critical for Lucene's `.tip`, `.tim` index files)
- Atomic rename (needed for Lucene commit protocol — `segments_N`)
- File locking (needed for IndexWriter)
- Append operations (needed for translog)

---

## 3. Three Possible Approaches

### Approach A: Extend the Existing Remote Store Model (Recommended Starting Point)

**What**: Enhance `CompositeDirectory` to make the remote store the **source of truth** rather than a backup copy. Local storage becomes pure cache.

**Effort**: Medium (6-12 months, 2-3 engineers)

**Architecture**:
```
┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│   Node A     │     │   Node B     │     │   Node C     │
│ (compute)    │     │ (compute)    │     │ (compute)    │
│              │     │              │     │              │
│ ┌──────────┐ │     │ ┌──────────┐ │     │ ┌──────────┐ │
│ │FileCache │ │     │ │FileCache │ │     │ │FileCache │ │
│ │(hot data)│ │     │ │(hot data)│ │     │ │(hot data)│ │
│ └────┬─────┘ │     │ └────┬─────┘ │     │ └────┬─────┘ │
└──────┼───────┘     └──────┼───────┘     └──────┼───────┘
       │                    │                    │
       └────────────────────┼────────────────────┘
                            │
                  ┌─────────▼─────────┐
                  │   Object Store    │
                  │   (S3 / GCS)      │
                  │                   │
                  │  Source of Truth   │
                  │  for all segments  │
                  └───────────────────┘
```

**What needs to change**:

1. **Shard reassignment without data copy**: When a shard moves from Node A to Node B:
   - Node B creates a `CompositeDirectory` pointing to the same remote path
   - Node B's `FileCache` warms up on-demand (or pre-warms critical files like `.tip`, `.tim`)
   - Node A releases its cache entries
   - **No segment copy needed** — just metadata update in cluster state

2. **Write path stays local-first**: The primary still writes to local disk, then uploads to remote. This is already how `RemoteFsTranslog` and the refresh listener work.

3. **Cache warming strategy**: On shard assignment, pre-fetch:
   - `segments_N` (commit metadata)
   - `.tip` and `.tim` files (term index, critical for searches)
   - `.doc` files (postings, read during every query)
   - Leave `.fdt` (stored fields) for on-demand fetch

**Key files to modify**:
- `cluster/routing/allocation/` — Skip peer recovery when remote store is enabled
- `indices/recovery/PeerRecoveryTargetService.java` — Use remote-store recovery path
- `index/shard/IndexShard.java` — Shard init reads from remote store directly
- `index/store/CompositeDirectory.java` — Add pre-warming, improve cache eviction

**What exists today**: The `RemoteStoreReplicationSource` already allows replicas to pull from remote store. The gap is that **primary shards still assume local-first storage**, and shard allocation still triggers full peer recovery.

### Approach B: True Distributed Filesystem (Colossus-like)

**What**: Build or integrate a POSIX-compatible distributed filesystem that Lucene can use directly via standard `FSDirectory`.

**Effort**: Very High (2-4 years, 5-10 engineers) if building from scratch

**Options**:

1. **Use existing DFS**: Mount a distributed filesystem (CephFS, JuiceFS, WekaFS, DAOS) on each node
   - Lucene's `MMapDirectory` or `NIOFSDirectory` would work **unmodified**
   - Challenge: Latency must be <1ms for random reads (eliminates NFS, most network filesystems)
   - Best candidates: **JuiceFS** (S3-backed, POSIX, good latency with local caching) or **CephFS** (battle-tested)

2. **Build a custom DFS layer**: Like Colossus
   - Metadata service: Track which chunks belong to which segment files
   - Data service: Store chunks across cluster, serve reads
   - Client library: Implement Lucene `Directory` that talks to the DFS
   - **This is essentially building a new database** — extremely ambitious

**Architecture with JuiceFS example**:
```
┌──────────────┐     ┌──────────────┐
│   Node A     │     │   Node B     │
│              │     │              │
│  /mnt/jfs/   │     │  /mnt/jfs/   │  ← Same filesystem namespace
│  indices/    │     │  indices/    │
│  ├─ idx1/    │     │  ├─ idx1/    │
│  │  └─ 0/   │     │  │  └─ 0/   │  ← Same shard visible from both nodes
│              │     │              │
│  MMapDir     │     │  MMapDir     │  ← Standard Lucene directory, no changes
└──────┬───────┘     └──────┬───────┘
       │                    │
       └────────┬───────────┘
                │
       ┌────────▼────────┐
       │   JuiceFS       │
       │ ┌─────────────┐ │
       │ │ Metadata    │ │  (Redis/TiKV)
       │ │ Service     │ │
       │ └─────────────┘ │
       │ ┌─────────────┐ │
       │ │ Object Store│ │  (S3)
       │ │ (data)      │ │
       │ └─────────────┘ │
       └─────────────────┘
```

**Why this is hard**:
- Lucene relies on `mmap()` for performance — DFS must support efficient memory mapping
- Lucene's `IndexWriter` uses file locks (`write.lock`) — DFS must support distributed locks
- Merge operations create large temporary files and do atomic renames — DFS must handle this
- Concurrent readers and one writer per shard — DFS must handle read/write coordination

### Approach C: Hybrid — Remote Store + Smart Caching (What AWS Likely Does)

**What**: Amazon OpenSearch Serverless almost certainly uses a variant of Approach A, enhanced with:
- **Tiered caching**: SSD cache on compute nodes + S3 as durable storage
- **Segment-level routing**: Route searches to nodes that have segments warm in cache
- **Separation of indexing and search**: Indexing nodes write + upload, search nodes read from cache/S3
- **No shard concept exposed**: Internally still uses shards but auto-manages allocation

**Evidence from the codebase**:
- `CompositeDirectory` is marked `@ExperimentalApi` — actively being developed
- `FileCache` has sophisticated statistics tracking (block files, full files, pinned)
- `RemoteSnapshotDirectoryFactory` enables reading directly from snapshots in S3
- `OnDemandBlockSnapshotIndexInput` reads 8MB blocks on-demand
- `search-only` replica support exists in `RemoteStoreReplicationSource`

---

## 4. Detailed Gap Analysis

### 4.1 What Works Today

| Feature | Status | Notes |
|---------|--------|-------|
| Segment upload to S3/GCS | Production | `RemoteSegmentStoreDirectory` since v2.3 |
| Translog upload to S3/GCS | Production | `RemoteFsTranslog` |
| Replica reads from remote store | Production | `RemoteStoreReplicationSource` |
| Block-level on-demand reads | Production | `OnDemandBlockSnapshotIndexInput`, 8MB blocks |
| Local file caching with LRU | Production | `FileCache` with ref-counting |
| Composite local+remote directory | Experimental | `CompositeDirectory` |
| Distributed lock management | Production | `RemoteStoreLockManager` |
| Segment metadata in remote store | Production | `RemoteSegmentMetadata` with versioned codec |

### 4.2 Gaps for Full Disaggregation

| Gap | Difficulty | Description |
|-----|-----------|-------------|
| **Primary shard remote-first writes** | Hard | Primary still writes locally then uploads. Need to support writing directly to remote or making upload synchronous with commit. |
| **Zero-copy shard reassignment** | Medium | Shard allocation still triggers peer recovery even with remote store. Need to short-circuit to "just point at remote path + warm cache". |
| **Cache warming on assignment** | Medium | No pre-warming strategy when a shard is assigned to a new node. Need intelligent prefetch of hot files. |
| **Latency for random reads** | Hard | S3 first-byte latency (~50-100ms) is too high for uncached reads. Need aggressive caching or a lower-latency storage tier. |
| **IndexWriter lock coordination** | Hard | Lucene's IndexWriter assumes exclusive file lock on local filesystem. Distributed lock semantics needed for multi-writer. |
| **Merge coordination** | Medium | Merges create temporary files and do atomic renames. With remote store, merge output must be uploaded before the rename/commit. Already partially handled. |
| **Translog durability** | Medium | `RemoteFsTranslog` uploads after local fsync. For full disaggregation, translog must be durable in remote store before acknowledging write. Adds latency. |
| **Search latency SLA** | Hard | Uncached searches will be slow. Need SLA-aware cache management and potentially tiered search (hot/warm/cold). |

### 4.3 The Latency Problem (The Hardest Part)

Lucene access patterns are **hostile to high-latency storage**:

```
A single search query touches:
1. segments_N           (1 read, small)     — which segments exist
2. .si files            (N reads, small)    — segment info
3. .tip files           (N reads, small)    — term index (FST) ← MUST be cached
4. .tim files           (N seeks, medium)   — term dictionary ← should be cached
5. .doc files           (N seeks, medium)   — postings lists ← ideally cached
6. .dvd/.dvm files      (N seeks, varies)   — doc values (sort/agg)
7. .fdt/.fdx files      (N seeks, large)    — stored fields (optional, for _source)
```

If `.tip` and `.tim` aren't cached, **every search does 2N random reads to remote storage**. With 10 segments and 50ms S3 latency, that's 1 second just for term lookups.

**Solution**: The existing `FileCache` + `CompositeDirectory` architecture handles this well **if cache hit rate is high**. For a true Colossus model, you'd need a storage layer with <1ms random read latency (NVMe-backed, not S3).

---

## 5. Recommended Roadmap

### Phase 1: Zero-Copy Shard Reassignment (3-6 months)
*Biggest bang for the buck — directly addresses your scaling pain point*

1. When remote store is enabled and a shard needs to move:
   - Skip peer recovery entirely
   - New node creates `CompositeDirectory` pointing to existing remote store path
   - Warm critical files (`.tip`, `.tim`, `segments_N`) into `FileCache`
   - Mark shard as ready once critical files are warm

2. **Key changes**:
   - `BalancedShardsAllocator` / `AllocationDeciders` — Prefer nodes with warm caches
   - `PeerRecoveryTargetService` — Short-circuit to remote-store recovery
   - `IndexShard.recoverFromRemoteStore()` — Add pre-warming hooks
   - `FileCache` — Add priority-based pre-warming API

### Phase 2: Search-Compute Separation (6-12 months)
*Enable independent scaling of indexing and search*

1. Search-only nodes that read entirely from remote store + cache
2. Indexing nodes that write locally and upload
3. Already partially supported via `search-only` replica code paths

### Phase 3: Evaluate DFS Integration (Research, 3-6 months)
*If S3 latency is unacceptable for your use case*

1. Benchmark JuiceFS or CephFS with Lucene workloads
2. Key metrics: random read latency p50/p99, sequential throughput, lock performance
3. If feasible, implement as a `DirectoryFactory` plugin — the extension point already exists

### Phase 4: Full Disaggregation (12-24 months)
*The Colossus vision*

1. Remote-first writes (synchronous upload on commit)
2. Smart segment routing (route queries to nodes that have hot segments)
3. Dynamic scale-to-zero (no local state, all segments in remote store)
4. This is essentially what AWS OpenSearch Serverless does

---

## 6. What AWS Is Likely Doing (OpenSearch Serverless)

Based on public AWS documentation and the code patterns in the OpenSearch codebase, OpenSearch Serverless likely:

1. **Uses S3 as the segment store** — The entire `RemoteSegmentStoreDirectory` / `RemoteFsTranslog` stack
2. **Has NVMe-backed compute nodes** with large `FileCache` instances — This solves the latency problem
3. **Fully separates indexing and search** — Different OCU (OpenSearch Compute Unit) types
4. **Auto-scales compute independently** — Since segments are in S3, spinning up a new search node = warm cache + serve
5. **Manages shard allocation internally** — Users don't see shards; AWS routes queries to appropriate compute nodes
6. **Uses the `CompositeDirectory` pattern** — Or an enhanced internal version of it

**The key difference from what you'd build**: AWS has infinite NVMe-backed caching capacity and sub-millisecond S3 access within their network. On-premises or in standard cloud, you'd need to be more careful about cache sizing and warming.

---

## 7. Quick Start: Trying the Existing Remote Store

You can enable remote store today without any code changes:

```yaml
# opensearch.yml
node.attr.remote_store.segment.repository: my-s3-repo
node.attr.remote_store.translog.repository: my-s3-repo

# Register a snapshot repository
PUT _snapshot/my-s3-repo
{
  "type": "s3",
  "settings": {
    "bucket": "my-opensearch-segments",
    "region": "us-east-1"
  }
}

# Create index with remote store enabled
PUT /my-index
{
  "settings": {
    "index": {
      "replication.type": "SEGMENT",
      "remote_store.enabled": true,
      "remote_store.segment.repository": "my-s3-repo",
      "remote_store.translog.repository": "my-s3-repo"
    }
  }
}
```

This gives you:
- Segments automatically uploaded to S3 on each refresh
- Replicas pull from S3 (no peer-to-peer copy)
- Recovery from S3 on node failure
- You **still** have local storage, but it's now backed up remotely

---

## 8. Conclusion

**You're right that this is the future of search infrastructure.** The disaggregated storage model is superior for operational simplicity and elastic scaling. The good news is that OpenSearch has already invested heavily in this direction.

The most impactful near-term contribution would be **Phase 1: zero-copy shard reassignment**. This directly addresses the "redistribute data when scaling" pain point you described, leverages the existing remote store infrastructure, and doesn't require building or integrating a distributed filesystem.

For the full Colossus vision, the path is:
1. **Remote store** (exists) → eliminates data loss risk
2. **Zero-copy reassignment** (buildable) → eliminates data movement on scaling
3. **Search-compute separation** (partially exists) → enables independent scaling
4. **DFS integration** (research needed) → eliminates latency concerns
5. **Full disaggregation** (hard) → the Colossus/Serverless dream

The architecture is ready for this evolution. The plugin system (`IndexStorePlugin.DirectoryFactory`) means you can even prototype a DFS-backed Directory without forking OpenSearch.

---

## 9. Prior Art: Lucene over Distributed/Remote Filesystems

There is significant precedent for running Lucene over non-local storage:

| Project | Storage Backend | Approach | Status |
|---------|----------------|----------|--------|
| **OpenSearch Remote Store** | S3, Azure Blob, GCS | Upload segments after refresh; replicas pull from remote | GA (OpenSearch 2.10+) |
| **Solr HdfsDirectory** | HDFS (also S3 via s3a) | Custom Directory with off-heap block cache | Mature, deprecated in Solr 9 |
| **lucene-hdfs-directory** (Booz Allen) | HDFS | Refactored from Apache Blur; block cache | Open source |
| **lucene-s3directory** | S3 | Naive Directory→S3 mapping; uses legal holds for locking | Community project |
| **Infinispan Lucene Directory** | Infinispan (distributed cache) | Stores index in cluster-wide shared memory | Production-grade |
| **Nixiesearch** | S3 | Stateless Lucene over S3; read-through caching; GraalVM | Active open source |
| **Quickwit** | S3, GCS, Azure Blob | Tantivy (Rust Lucene-like) over object storage; custom format needing only 3 random seeks | Active; indexes 1 PB/day |
| **Apache Lucene Issue #13868** | S3 / Object Stores | Proposal to add native S3 Directory to Lucene core | Under discussion |

### Key Learnings from Prior Art

1. **Caching is everything**: Solr's HDFS block cache, Nixiesearch's read-through cache, and Quickwit's "hotcache" all demonstrate that a well-designed local cache makes remote storage viable. Without caching, every query hits remote storage and performance is unacceptable.

2. **Minimize random seeks**: Quickwit specifically designed a custom index format requiring only 3 random seeks on the critical path. Standard Lucene format requires many more. This is a fundamental tension.

3. **S3 consistency is solved**: Since December 2020, S3 provides strong read-after-write consistency. This removed the biggest historical obstacle to using S3 as a Lucene backend.

4. **Merge is expensive remotely**: Download N segments → merge locally → upload result → delete old. For large segments (5+ GB), this requires multipart uploads and careful checksum verification.

5. **Lucene 10 helps**: The `IndexInput#prefetch` API in Lucene 10 allows parallelizing I/O within a single thread, significantly benefiting remote storage backends.

---

## 10. What AWS OpenSearch Serverless Actually Does

Based on public AWS documentation and re:Invent talks:

- **S3 is the segment store**: Indexing OCUs write segments locally, flush to S3. Write acknowledgment requires S3 durability.
- **Compute units**: Each OCU = 1 vCPU, 6 GiB RAM, 120 GiB local SSD cache. Half-OCUs (0.5 vCPU) available since Aug 2024.
- **Indexing and search scale independently**: Different OCU pools, no coupling.
- **Search OCUs download from S3**: They cache segments on local ephemeral SSD and execute queries against cached data.
- **10-second refresh interval**: Trades freshness for efficiency in the S3 upload cycle.

A related academic paper from UBC, "Serverless Elasticsearch: the Architecture Transformation from Stateful to Stateless", describes Elastic's similar approach: offloading translog, segments, and cluster metadata to object storage.

---

## 11. OpenSearch Community Roadmap RFCs

The OpenSearch community is actively working toward disaggregated storage:

- **[Issue #2578](https://github.com/opensearch-project/OpenSearch/issues/2578)** — High Level Vision for Storage: lays out the long-term architecture
- **[Issue #14637](https://github.com/opensearch-project/OpenSearch/issues/14637)** — Separation of Compute & Storage: proposes stateless nodes with Kafka for unindexed data and S3 for indexed data
- **[Issue #6528](https://github.com/opensearch-project/OpenSearch/issues/6528)** — Add Search to Remote-backed Storage: extends remote store to support native search on S3-resident data
- **[Issue #2700](https://github.com/opensearch-project/OpenSearch/issues/2700)** — Design Proposal: Remote Storage

These RFCs align closely with the Colossus-inspired architecture you're envisioning. The community is moving in this direction — contributing to these efforts would accelerate the timeline significantly.

---

## 12. Key Source Files in the OpenSearch Codebase

For anyone wanting to dive deeper, here are the critical files organized by subsystem:

### Storage Layer
- `server/src/main/java/org/opensearch/index/store/Store.java` — Main store abstraction (~2000 lines)
- `server/src/main/java/org/opensearch/index/store/FsDirectoryFactory.java` — Local filesystem directory creation
- `server/src/main/java/org/opensearch/index/store/RemoteDirectory.java` — Blob store Directory wrapper
- `server/src/main/java/org/opensearch/index/store/RemoteSegmentStoreDirectory.java` — Segment versioning + remote metadata
- `server/src/main/java/org/opensearch/index/store/CompositeDirectory.java` — Hybrid local+remote (experimental)
- `server/src/main/java/org/opensearch/index/store/DefaultCompositeDirectoryFactory.java` — Factory for CompositeDirectory

### Caching
- `server/src/main/java/org/opensearch/index/store/remote/filecache/FileCache.java` — LRU cache with ref-counting
- `server/src/main/java/org/opensearch/index/store/remote/utils/TransferManager.java` — Blob→IndexInput adapter
- `server/src/main/java/org/opensearch/index/store/remote/file/OnDemandBlockSnapshotIndexInput.java` — 8MB block reads

### Replication & Recovery
- `server/src/main/java/org/opensearch/indices/replication/RemoteStoreReplicationSource.java` — Replica reads from remote
- `server/src/main/java/org/opensearch/indices/recovery/PeerRecoveryTargetService.java` — Peer recovery orchestration
- `server/src/main/java/org/opensearch/indices/recovery/RemoteStorePeerRecoverySourceHandler.java` — Remote-store recovery

### Translog
- `server/src/main/java/org/opensearch/index/translog/RemoteFsTranslog.java` — Remote-backed write-ahead log

### Plugin Extension Points
- `server/src/main/java/org/opensearch/plugins/IndexStorePlugin.java` — DirectoryFactory, CompositeDirectoryFactory, StoreFactory interfaces
- `server/src/main/java/org/opensearch/index/IndexModule.java` — Wiring of directory factories into index creation

### Allocation
- `server/src/main/java/org/opensearch/cluster/routing/allocation/allocator/BalancedShardsAllocator.java` — Shard placement decisions
- `server/src/main/java/org/opensearch/cluster/routing/allocation/AllocationService.java` — Allocation orchestration
