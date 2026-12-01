# UnitDrive (DFS-Rust)

[![Rust](https://img.shields.io/badge/Rust-1.85%2B-orange?logo=rust)](https://www.rust-lang.org/)
[![gRPC](https://img.shields.io/badge/gRPC-Tonic%200.14-blue?logo=grpc)](https://grpc.io/)
[![SQLite](https://img.shields.io/badge/Metadata-SQLite%20WAL-003B57?logo=sqlite)](https://www.sqlite.org/)
[![Astro](https://img.shields.io/badge/Web%20Portal-Astro%20SSR%20%2B%20React-BC52EE?logo=astro)](https://astro.build/)
[![Docker](https://img.shields.io/badge/Deploy-Docker%20Compose-2496ED?logo=docker)](https://www.docker.com/)

**UnitDrive** is a high-performance, fault-tolerant, self-healing **Distributed File System (DFS)** built in **Rust** with a strict separation between the **Control Plane** and the **Data Plane** (inspired by GFS/HDFS), paired with a real-time **Astro SSR + React** web portal.

---

## Table of Contents

- [Key Features](#key-features)
- [Cluster Topology & Architecture](#cluster-topology--architecture)
- [Tech Stack & Project Structure](#tech-stack--project-structure)
- [Quick Start](#quick-start)
- [Basic Operations (cURL)](#basic-operations-curl)
- [Resilience & Self-Healing Test](#resilience--self-healing-test)
- [Docker Ports & Services](#docker-ports--services)
- [Documentation](#documentation)
- [Team](#team)

---

## Key Features

- **Strict Control / Data Plane Separation:** The `orchestrator` manages metadata, chunk placement, and health state in SQLite (WAL mode), while `worker` daemons store and stream raw binary chunks over gRPC.
- **Content-Addressed Chunk Storage:** Files are split into verifiable chunks with SHA-256 checksums for end-to-end integrity.
- **Anti-Affinity Replication:** Configurable replication factor (`DFS_REPLICATION_FACTOR`, default `2`) distributes replicas across distinct worker nodes.
- **Self-Healing & Reconciliation:** Background failure detection (`FailureDetector`) and reconciliation (`ReconciliationEngine`) automatically re-replicate under-replicated chunks and purge orphaned blocks when nodes rejoin.
- **Streaming Pipelines with Failover:** Multipart streaming uploads and chunked downloads with automatic fallback to healthy replica nodes.
- **File Versioning:** Upload multiple versions of the same virtual path, inspect version history, download specific versions, or delete selectively.
- **Observability Web Portal:** Live cluster health dashboard (`HEALTHY`, `DEGRADED`, `CRITICAL`), capacity telemetry, node management, and interactive file explorer.

---

## Cluster Topology & Architecture

```mermaid
graph TD
    User[Browser / CLI / HTTP Client] -->|UI :4321| WEB[Web Portal - Astro SSR + React]
    WEB -->|REST Proxy :3000| ORQ[Orchestrator - Control Plane]
    User -->|HTTP REST :3000| ORQ

    subgraph Control Plane
        ORQ <-->|WAL Mode / ACID| DB[(SQLite Metadata Catalog)]
        ORQ -->|Anti-Affinity| PE[Placement Engine]
        ORQ -->|Self-Healing & Audit| RE[Reconciliation Engine]
    end

    subgraph Private Docker Network - dfs-net
        ORQ <==>|gRPC :50050 / :50051| W1[(Worker 1)]
        ORQ <==>|gRPC :50050 / :50051| W2[(Worker 2)]
        ORQ <==>|gRPC :50050 / :50051| W3[(Worker 3)]
    end

    subgraph Content-Addressed Local Storage
        W1 --- D1[data/worker-1/chunks]
        W2 --- D2[data/worker-2/chunks]
        W3 --- D3[data/worker-3/chunks]
    end
```

---

## Tech Stack & Project Structure

| Layer | Technology |
| :--- | :--- |
| **Backend & Daemons** | Rust (Workspace), Tokio, Axum 0.8, Tonic 0.14 (gRPC + Protobuf) |
| **Metadata Catalog** | SQLite via SQLx 0.9 (ACID transactions & WAL mode) |
| **Frontend Portal** | Astro 7 (SSR standalone), React 19, Tailwind CSS v4, Lucide Icons |
| **Containerization** | Multi-stage Dockerfiles (`cargo-chef` for Rust, Node 22 for Astro) |

```text
.
├── Cargo.toml                  # Rust workspace definition
├── Dockerfile                  # Multi-stage cargo-chef build (orchestrator & worker)
├── docker-compose.yml          # Full 5-service cluster (orchestrator, 3 workers, web-portal)
├── proto/dfs.proto             # gRPC service & message contracts
├── crates/
│   ├── common/                 # Shared Protobuf/gRPC generated types
│   ├── orchestrator/           # Control plane, SQLite catalog, HTTP REST API, pipelines & tests
│   └── worker/                 # Storage daemon, content-addressed engine, heartbeats & tests
├── frontend/                   # Astro SSR + React web dashboard & file explorer
└── docs/                       # Architecture, execution flows and API specifications
```

---

## Quick Start

### Prerequisites
- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/)
- *(Optional for local development)* Rust 1.85+ (`cargo`) and Node.js 22+ (`npm`)

### 1. Deploy the Full Cluster with Docker
Build and start the orchestrator, 3 worker nodes, and the web portal:

```bash
docker compose up --build -d
```

- **Web Portal:** [http://localhost:4321](http://localhost:4321)
- **Orchestrator REST API:** [http://localhost:3000](http://localhost:3000)

### 2. Verify Cluster Health
```bash
curl -s http://localhost:3000/api/v1/cluster/status | jq .
```

Expected response summary:
```json
{
  "cluster_health": "HEALTHY",
  "capacity": {
    "total_capacity_bytes": 3221225472,
    "available_capacity_bytes": 3221225472,
    "used_capacity_bytes": 0,
    "used_pct": 0.0
  },
  "catalog": {
    "total_files": 0,
    "total_versions": 0,
    "total_chunk_replicas": 0,
    "pending_purges_count": 0,
    "replication_factor": 2
  },
  "nodes": [
    { "hostname": "worker-1", "network_address": "worker-1:50051", "status": "HEALTHY", "is_active": true },
    { "hostname": "worker-2", "network_address": "worker-2:50051", "status": "HEALTHY", "is_active": true },
    { "hostname": "worker-3", "network_address": "worker-3:50051", "status": "HEALTHY", "is_active": true }
  ]
}
```

### 3. Local Development & Tests (Without Docker)
```bash
# Run full Rust unit & integration test suite
cargo test

# Build frontend
cd frontend && npm install && npm run build
```

---

## Basic Operations (cURL)

### Upload a File (Multipart Streaming Multi-Replica)
```bash
curl -X POST http://localhost:3000/api/v1/files/upload \
  -F "path=/docs/ejemplo.txt" \
  -F "file=@./README.md"
```

### Download a File (Streaming with Automatic Failover)
```bash
# By virtual path:
curl -OJ "http://localhost:3000/api/v1/files/download?path=/docs/ejemplo.txt"

# By file UUID:
curl -OJ http://localhost:3000/api/v1/files/<file_id>/download
```

### Delete a File or Specific Version (Distributed Purge)
```bash
# Delete a specific version:
curl -X DELETE "http://localhost:3000/api/v1/files?path=/docs/ejemplo.txt&version=1"

# Cascade delete the entire file:
curl -X DELETE "http://localhost:3000/api/v1/files?path=/docs/ejemplo.txt"
```

---

## Resilience & Self-Healing Test

Verify fault tolerance on a live running cluster:

1. **Simulate a node failure:**
   ```bash
   docker compose stop worker-2
   ```
2. **Check cluster status:**
   ```bash
   curl -s http://localhost:3000/api/v1/cluster/status | jq .cluster_health
   # Returns "DEGRADED"
   ```
3. **Automatic Self-Healing:**
   The orchestrator's `ReconciliationEngine` detects under-replicated chunks (`DFS_REPLICATION_FACTOR=2`) and re-replicates them from `worker-1` to `worker-3` in the background.
4. **Restore the failed node:**
   ```bash
   docker compose start worker-2
   ```
   Upon reconnecting, `worker-2` sends a heartbeat, receives `trigger_full_sync = true`, its inventory is audited, orphaned blocks are purged, and the cluster returns to `"HEALTHY"`.

---

## Docker Ports & Services

| Service | Container | Internal Port | Host Port | Protocol | Purpose |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `web-portal` | `dfs-web-portal` | `4321` | `4321` | HTTP | Astro SSR Web UI & Proxy API |
| `orchestrator` | `dfs-orchestrator` | `3000` | `3000` | HTTP / REST | File ingestion, download & telemetry API |
| `orchestrator` | `dfs-orchestrator` | `50050` | `50050` | gRPC | Worker registration & heartbeat receiver |
| `worker-1` | `dfs-worker-1` | `50051` | `50051` | gRPC | Storage Daemon (Node 1) |
| `worker-2` | `dfs-worker-2` | `50051` | `50052` | gRPC | Storage Daemon (Node 2) |
| `worker-3` | `dfs-worker-3` | `50051` | `50053` | gRPC | Storage Daemon (Node 3) |

---

## Documentation

- [System Architecture & Components](docs/architecture.md)
- [Execution Flows & Mermaid Diagrams](docs/flows.md)
- [REST & gRPC API Specification](docs/api.md)

---

## Team

| Contributor | Role / Focus Area |
| :--- | :--- |
| **Elmarcianito.GtR** | Workspace Setup, Protobuf/gRPC Contracts, SQLite Catalog & Docker Orchestration |
| **Misael1989** | Worker Storage Engine, Content-Addressed Chunks, Heartbeat & Worker gRPC |
| **javyto1111** | Placement Engine, Failure Detector, Cluster Telemetry & Reconciliation Engine |
| **pepemiliano3-crypto** | Streaming Upload/Download/Delete Pipelines & HTTP REST API |
| **Maxo2006** | Technical Documentation & Astro SSR / React Web Portal |
