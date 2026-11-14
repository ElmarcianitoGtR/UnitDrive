# Arquitectura del Sistema de Archivos Distribuido (DFS-Rust)

Este documento define la topología, los modelos de consistencia, los protocolos de comunicación y las decisiones de diseño para el Sistema de Archivos Distribuido. El diseño abstrae la capa física de ejecución, garantizando que los nodos operen de forma transparente tanto en contenedores locales (`Docker`) como en computadoras físicas independientes distribuidas en una red de área local (`LAN`) o extendida (`WAN`).

---

## 1. Topología del Sistema y Modelo de Red

El sistema desacopla de forma estricta el **plano de control** (metadatos, estado del clúster, consenso y políticas de replicación) del **plano de almacenamiento** (bloques de datos binarios y validación criptográfica en disco).

```mermaid
graph TD
    subgraph Clientes
        WEB[Portal Web Astro / SSR]
        CLI[CLI Client / SDK]
    end

    subgraph Plano de Control
        ORQ[Orquestador Tokio / Axum / Tonic]
        DB[(Metadata Store SQLite / WAL)]
    end

    subgraph Plano de Almacenamiento Dinámico
        W1[Nodo Worker 1<br/>Bare-Metal / PC 1]
        W2[Nodo Worker 2<br/>Bare-Metal / PC 2]
        W3[Nodo Worker 3<br/>Docker Container]
        W4[Nodo Worker N<br/>Servidor Remoto]
    end

    WEB -->|HTTP/REST / OpenAPI| ORQ
    CLI -->|HTTP/REST / Streaming| ORQ
    ORQ <-->|Control State| DB
    ORQ <==>|gRPC / Streaming: Heartbeat & Chunks| W1
    ORQ <==>|gRPC / Streaming: Heartbeat & Chunks| W2
    ORQ <==>|gRPC / Streaming: Heartbeat & Chunks| W3
    ORQ <==>|gRPC / Streaming: Heartbeat & Chunks| W4

```
### Abstracción Bare-Metal vs. Contenedores
Para que un nodo corra indistintamente en una máquina física o en un contenedor Docker, el sistema establece los siguientes contratos:
* **Identidad Desacoplada de la Red:** Cada worker genera y persiste un `node_id` (UUID v4) en su almacenamiento local (`/var/lib/dfs/node_id` o `./storage/.node_id`). La dirección IP o hostname reportado en el registro puede cambiar (por ejemplo, tras un reinicio de interfaz DHCP), pero su identidad en el catálogo permanece inmutable.
* **Binding y Anuncio de Red Configurable:** Los workers se vinculan localmente a `0.0.0.0:<PORT>` o interfaces específicas mediante `DFS_BIND_ADDR`, y anuncian su endpoint público/LAN mediante `DFS_ADVERTISED_ADDR`. En computadoras reales se publica la IP de red local accesible por el orquestador (`192.168.x.x`); en Docker, el nombre del servicio de red interna.
* **Descubrimiento Outbound:** Los workers son quienes inician la conexión hacia el orquestador (`DFS_ORCHESTRATOR_URL`). Esto garantiza interoperabilidad a través de firewalls o subredes con NAT unidireccional.
---
## 2. Componentes del Sistema

### 2.1 Orquestador (`crates/orchestrator`)
* **Motor Asíncrono:** Desarrollado en Rust con `tokio`, exponiendo APIs HTTP con `axum` para clientes web/CLI y consumiendo clientes `tonic` (gRPC) hacia los workers.
* **Catálogo de Metadatos:** SQLite en modo WAL (`Write-Ahead Logging`) para lecturas concurrentes sin bloqueo de transacciones de subida.
* **Failure Detector (Detector de Fallos):** Tarea asíncrona (`tokio::spawn`) con ventana de tiempo configurable ($T_{\text{heartbeat}} = 3\text{ s}$, $T_{\text{timeout}} = 10\text{ s}$). Si un nodo no responde, se marca como `NODE_STATUS_OFFLINE` y se programa la reasignación de réplicas.
* **Planificador de Colocación (Chunk Placement Engine):**
  * Prioriza nodos con menor porcentaje de ocupación de disco relativo ($\text{available} / \text{total}$).
  * En despliegues multi-nodo físicos, distribuye las réplicas en hosts con distinta IP para prevenir pérdidas por caída de hardware local.
* **Motor de Reconciliación y Auto-Recuperación (Self-Healing Engine):**
  * Tarea periódica en segundo plano (`tokio::spawn`, intervalo configurable `DFS_RECONCILIATION_INTERVAL_SECS`, default 15s).
  * Audita proactivamente chunks con réplicas activas menores al factor de replicación y orquesta la re-replicación en puente vía el orquestador (`RetrieveChunk` -> `StoreChunk`).
  * Drena órdenes diferidas en `pending_purges` cuando los workers desconectados se reincorporan en estado `HEALTHY`.
* **Servicio de Diagnóstico y Telemetría del Clúster (`ClusterService`):**
  * Provee métricas consolidadas en tiempo real para el portal web (Astro) vía `GET /api/v1/cluster/status`.
  * Computa la salud global (`HEALTHY`, `DEGRADED`, `CRITICAL`), capacidad física total/disponible/usada, métricas del catálogo e inventario individual de cada worker con detección de actividad.
### 2.2 Nodo de Almacenamiento / Worker (`crates/worker`)
* **Daemon Independiente:** Binario estático compilado en Rust de huella de memoria mínima ($< 30\text{ MB}$ en reposo).
* **Almacenamiento Local (Content-Addressed Storage):**
  * Los bloques se almacenan en el sistema de archivos local bajo la ruta:
    `${STORAGE_PATH}/chunks/{file_id}/{version}/chunk_{index}.bin`
  * No expone la estructura interna de archivos del sistema operativo anfitrión.
* **Integridad Criptográfica en Streaming:** Procesa al vuelo el digest SHA-256 (`sha2`) conforme recibe los paquetes del stream gRPC. Si el digest final no coincide con el encabezado de metadatos, el chunk temporal se purga inmediatamente.
* **Telemetría de Sistema:** Inspecciona el espacio físico disponible y total mediante APIs del sistema operativo anfitrión (`sysinfo`).
### 2.3 Portal de Control y Explorador (`frontend-astro`)
* Aplicación web con renderizado en servidor (Astro SSR) para administración y exploración.
* Dashboard operativo: telemetría gráfica en tiempo real de computadoras físicas y contenedores (semáforo de salud, espacio en disco, latencia).
* Explorador de versiones de archivos y descarga directa vía streaming.
---

## 3. Protocolos y Flujos de Comunicación

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker (Bare-Metal / Docker)
    participant O as Orquestador
    participant DB as SQLite (Metadatos)
    participant C as Cliente (Web / CLI)
    Note over W,O: 1. Ciclo de Vida y Detección de Caídas
    W->>O: gRPC SendHeartbeat(UUID, DiskFree, CPU, Timestamp)
    O->>DB: UPDATE nodes SET last_seen = NOW(), status = 'HEALTHY'
    O-->>W: HeartbeatResponse(ack=true, server_time)
    Note over C,W: 2. Ingesta de Archivo (Upload con Streaming)
    C->>O: POST /api/v1/files/upload (Multi-part / Stream)
    O->>DB: SELECT best nodes for chunk placement
    O->>W: gRPC StoreChunk(Stream: Metadata + Bytes)
    Note over W: Computa SHA-256 al vuelo y escribe a disco
    W-->>O: StoreChunkResponse(success=true, verified_sha256)
    O->>DB: INSERT INTO file_chunks, INSERT INTO file_versions
    O-->>C: 201 Created (file_id, version, sha256)
    Note over O,W: 3. Detección de Falla de Máquina Física
    Note over O: Timeout de Heartbeat expirado (> 10s)
    O->>DB: UPDATE nodes SET status = 'OFFLINE' WHERE node_id = X
    O->>DB: SELECT chunks WHERE node_id = X AND replicas < TARGET
    O->>W: gRPC ReplicateChunk (desde nodo réplica hacia nuevo nodo sano)

```
---
## 4. Esquema de Base de Datos (Metadatos del Plano de Control)
```sql
-- Registro de nodos (físicos o virtuales)
CREATE TABLE nodes (
    node_id TEXT PRIMARY KEY,               -- UUID v4 persistente en el worker
    hostname TEXT NOT NULL,                -- Hostname de la máquina física / contenedor
    network_address TEXT NOT NULL,         -- IP:PUERTO accesible para gRPC
    total_disk_bytes INTEGER NOT NULL,
    available_disk_bytes INTEGER NOT NULL,
    status TEXT NOT NULL,                  -- 'HEALTHY', 'DEGRADED', 'OFFLINE'
    last_heartbeat_at TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Archivos lógicos (identidad virtual)

CREATE TABLE files (
    file_id TEXT PRIMARY KEY,              -- UUID lógico o ruta virtual (/docs/report.pdf)
    virtual_path TEXT NOT NULL UNIQUE,
    current_version INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
-- Historial inmutable de versiones
CREATE TABLE file_versions (
    version_id INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id TEXT NOT NULL REFERENCES files(file_id) ON DELETE CASCADE,
    version_number INTEGER NOT NULL,
    total_size_bytes INTEGER NOT NULL,
    sha256_digest TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(file_id, version_number)
);
-- Asignación física de bloques a nodos
CREATE TABLE chunk_replicas (
    replica_id INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id TEXT NOT NULL,
    version_number INTEGER NOT NULL,
    chunk_index INTEGER NOT NULL,
    node_id TEXT NOT NULL REFERENCES nodes(node_id),
    sha256_checksum TEXT NOT NULL,
    status TEXT NOT NULL,                  -- 'COMMITTED', 'CORRUPTED', 'SYNCING'
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY(file_id, version_number) REFERENCES file_versions(file_id, version_number) ON DELETE CASCADE
);
CREATE INDEX idx_nodes_status ON nodes(status);
CREATE INDEX idx_replicas_lookup ON chunk_replicas(file_id, version_number, chunk_index);

-- Cola de purgas diferidas para nodos caídos o inaccesibles
CREATE TABLE pending_purges (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    node_id TEXT NOT NULL,
    file_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    chunk_index INTEGER NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX idx_pending_purges_node ON pending_purges(node_id);
```
---
## 5. Estrategia de Versionado y Consistencia
1. **Inmutabilidad de Bloques (Write-Once-Read-Many):** Los bloques almacenados en los workers nunca se sobreescriben *in-place*. Toda modificación a un archivo crea un incremento de versión (`version_number + 1`) con sus respectivos chunks identificados por SHA-256.
2. **Atomicidad de Subida:** Si un archivo consta de múltiples fragmentos o réplicas y un worker cae a mitad de la transmisión, la transacción en SQLite se revierte y se despacha una orden `DeleteChunk` a los workers que hayan completado partes parciales, erradicando bloques huérfanos.
3. **Consistencia en Reanudación:** Si un nodo físico desconectado vuelve a estar en línea, el orquestador invoca `ListStoredChunks` para auditar el estado del disco contra la base de datos y depurar bloques obsoletos o desincronizados.
4. **Reensamblado en Streaming y Failover de Réplicas en Descarga:** Las descargas HTTP (`GET /api/v1/files/download` y `GET /api/v1/files/{file_id}/download`) no cargan archivos completos en RAM; transmiten los bloques secuencialmente hacia el cliente. Para cada chunk, el pipeline prioriza réplicas saludables por menor ocupación relativa de disco. Si la réplica primaria sufre un corte de conexión o corrupción de checksum, el pipeline conmuta en caliente a la siguiente réplica sin interrumpir la conexión del cliente HTTP.
5. **Borrado y Purga Distribuida Diferida:** La eliminación de versiones o archivos completos remueve registros del catálogo SQLite y despacha órdenes `DeleteChunk` concurrentes a los workers. Si algún worker está caído o inalcanzable, la orden se encola en `pending_purges` permitiendo al cliente recibir `200 OK` sin bloqueos ni errores espurios.
6. **Auto-Recuperación y Reconciliación de Réplicas (Self-Healing):** El motor `ReconciliationEngine` inspecciona periódicamente los metadatos de SQLite en busca de bloques sub-replicados causados por nodos caídos u `OFFLINE`. Para cada bloque sub-replicado, lee el contenido de un donante sano vía gRPC `RetrieveChunk`, utiliza el `PlacementEngine` para seleccionar un nuevo nodo sano libre de réplicas previas y re-replica mediante `StoreChunk`, actualizando atómicamente el catálogo con la nueva réplica `COMMITTED`. Asimismo, monitorea y drena de forma transparente la tabla `pending_purges` tan pronto los nodos reactivan su estado `HEALTHY`.
7. **Auditoría de Inventario Físico y Saneamiento de Huérfanos/Corruptos (`ListStoredChunks`):** En cada subida de bloque, el worker almacena atómicamente un archivo compañero `chunk_{index}.meta` con el checksum SHA-256 verificado y el tamaño en bytes. Durante la auditoría periódica (`DFS_INVENTORY_AUDIT_INTERVAL_SECS`, default 60s) o tras la reconexión de un nodo (`trigger_full_sync = true` en heartbeat), el orquestador consulta `ListStoredChunks`:
   - Si un bloque existe en el worker pero no en `chunk_replicas` (bloque huérfano), se envía inmediatamente una orden gRPC `DeleteChunk`.
   - Si una réplica asignada en `chunk_replicas` no existe en el worker o presenta un digest discrepante (bloque faltante o corrupto), se purga la réplica en base de datos y se ordena la eliminación física del bloque dañado, permitiendo que el Self-Healing re-replique de inmediato el fragmento desde un donante sano.
---
## 6. Despliegue e Interoperabilidad de Infraestructura
### Modo 1: Laboratorio en Contenedores (`docker-compose.yml`)
* **Compilación Eficiente:** `Dockerfile` multi-stage con `cargo-chef` (`planner`, `cacher`, `builder`, `runtime`) sobre `rust:slim-bookworm` y `debian:bookworm-slim`, cacheando la compilación del workspace entre crates.
* **Topología:** 1 Orquestador (`dfs-orchestrator`) + 3 Workers (`dfs-worker-1`, `dfs-worker-2`, `dfs-worker-3`) conectados a una red bridge privada (`dfs-net`).
* **Aislamiento de Almacenamiento:**
  * Orquestador: `./data/orchestrator:/data` (persistencia del catálogo SQLite WAL).
  * Workers: `./data/worker-1:/storage`, `./data/worker-2:/storage`, `./data/worker-3:/storage` (bloques y `.node_id`).
* **Resolución de Nombres DNS:** Cada worker anuncia su nombre de servicio en la red Docker (`DFS_ADVERTISED_ADDR=worker-1:50051`, etc.), permitiendo al plano de control conectarse dinámicamente mediante DNS interno.
* **Diagnóstico y Telemetría:** El endpoint `GET http://localhost:3000/api/v1/cluster/status` provee el estado consolidado de salud y capacidad para clientes y dashboards web.
### Modo 2: Clúster Bare-Metal Distribuido (PCs Físicas Reales)
* **Instalación:** Cada máquina compila o ejecuta el binario estático `./dfs-worker`.
* **Configuración por Variables de Entorno (`.env` o Servicio Systemd):**

  ```bash
  DFS_NODE_ID_FILE=/var/lib/dfs/node_id
  DFS_STORAGE_DIR=/mnt/storage/dfs_chunks
  DFS_BIND_ADDR=0.0.0.0:50051
  DFS_ADVERTISED_ADDR=192.168.1.120:50051
  DFS_ORCHESTRATOR_URL=http://192.168.1.50:50050
  ```
* **Manejo de Desconexiones Físicas:** El orquestador no asume que las IPs son estáticas; si un worker reinicia su interfaz y obtiene una nueva dirección IP vía DHCP, el handshake del primer heartbeat actualiza el campo `network_address` en la tabla `nodes` utilizando el `node_id` persistido en disco.
