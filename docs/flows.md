# Diagramas de Flujos y Ciclos de Vida (DFS-Rust)

Este documento detalla el comportamiento dinámico, los diagramas de secuencia y los protocolos de tolerancia a fallos del sistema.

---

## 1. Ciclo de Vida de Almacenamiento Local de Chunks (`StoreChunk`)

La operación de almacenamiento en cada nodo Worker está diseñada con **garantías ACID a nivel de bloque**, asegurando que ningún bloque corrupto o parcialmente transferido sea persistido o quede como archivo huérfano.

```mermaid
sequenceDiagram
    autonumber
    participant O as Orquestador
    participant W as Worker Daemon (Tonic)
    participant FS as File System (StorageEngine)
    participant H as Hasher (Sha256)

    Note over O,W: 1. Inicio de Transmisión gRPC
    O->>W: StoreChunkRequest(payload: Metadata { file_id, version, chunk_index, checksum })
    W->>FS: create_upload_session() -> crea chunk_{idx}.{uuid}.tmp
    W->>H: Sha256::new()

    Note over O,W: 2. Transmisión de Bytes en Streaming
    loop Paquetes de datos binarios (ej. 64 KB)
        O->>W: StoreChunkRequest(payload: Data { bytes })
        W->>FS: file.write_all(bytes)
        W->>H: hasher.update(bytes)
    end

    Note over W,FS: 3. Validación y Commit Atómico
    O-->>W: Fin del stream (EOF)
    W->>FS: file.flush()
    W->>H: calculated_hash = hex(hasher.finalize())

    alt calculated_hash == expected_checksum
        W->>FS: fs::rename(.tmp -> chunk_{index}.bin)
        W-->>O: StoreChunkResponse(success: true, verified_sha256, bytes_written)
    else Checksum Mismatch o Error de Red / I/O
        Note over W,FS: Rollback Atómico Inmediato (RAII Guard)
        W->>FS: fs::remove_file(.tmp)
        W-->>O: StoreChunkResponse(success: false, error_code: CHECKSUM_MISMATCH)
    end
```

### Garantía RAII contra Archivos Huérfanos
El tipo [`ChunkUploadSession`](file:///home/jaguar/Dev/Unit-Drive/crates/worker/src/storage.rs#L207-L277) implementa el trait `Drop`. Si el cliente o el orquestador abortan la conexión a mitad de la subida, o si la tarea de Tokio es cancelada, el destructor detecta que la sesión no fue confirmada (`!self.committed`) y purga inmediatamente el archivo temporal del disco con `std::fs::remove_file`.

---

## 2. Flujo de Recuperación en Streaming (`RetrieveChunk`)

Permite la lectura de bloques de almacenamiento con soporte para reanudación mediante `offset`.

```mermaid
sequenceDiagram
    autonumber
    participant C as Cliente / Orquestador
    participant W as Worker Daemon
    participant FS as File System (StorageEngine)

    C->>W: RetrieveChunkRequest(file_id, version, chunk_index, offset)
    W->>FS: open_chunk_reader(file_id, version, chunk_index, offset)

    alt Archivo no existe
        W-->>C: gRPC Status::not_found("Bloque no encontrado")
    else Archivo existe
        FS-->>W: File handle + total_size_bytes
        W-->>C: RetrieveChunkResponse(payload: Metadata { file_id, version, total_size })
        
        loop Lectura en bloques de 64 KB
            W->>FS: file.read(buf[64 KB])
            W-->>C: RetrieveChunkResponse(payload: Data { buf })
        end
        Note over W,C: Fin de archivo (EOF) -> Cierre limpio de canal mpsc
    end
```

---

## 3. Protocolo de Heartbeat, Telemetría y Reconexión Resiliente

El worker envía pulsos periódicos de disponibilidad y telemetría de disco/CPU hacia el orquestador en una tarea desacoplada de fondo (`tokio::spawn`), sin bloquear el arranque ni la operación del servidor gRPC local.

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker Daemon (Heartbeat Task)
    participant SYS as Sysinfo (CPU & Disks)
    participant FS as Local Chunks (/storage)
    participant O as Orquestador (OrchestratorService)

    Note over W: 1. Cadencia Nominal (cada 3 segundos)
    W->>SYS: refresh_cpu_usage() -> cpu_usage_pct
    W->>SYS: get_disk_telemetry() -> (total_disk, available_disk)
    W->>FS: count_stored_chunks() -> stored_chunks_count
    
    alt available_disk / total_disk < 0.05
        Note over W: status = NODE_STATUS_DEGRADED (Espacio crítico < 5%)
    else
        Note over W: status = NODE_STATUS_HEALTHY
    end

    Note over W,O: 2. Transmisión del Heartbeat
    W->>O: SendHeartbeat(node_id, status, disk_metrics, cpu_pct, advertised_address)
    
    alt Orquestador Disponible (ACK)
        O-->>W: HeartbeatResponse(acknowledged=true, server_time)
        Note over W: current_backoff = 1s; sleep(3s)
    else Orquestador No Disponible o Error de Red
        Note over W: Warning en logs (tracing::warn!)
        Note over W: Backoff Exponencial: sleep(current_backoff)
        Note over W: current_backoff = min(current_backoff * 2, 30s)
        Note over W: Reintento automático en siguiente ciclo
    end
```

---

## 4. Protocolo de Detección de Fallos y Recuperación de Nodos (`FailureDetector`)

El orquestador supervisa activamente la salud del clúster mediante una tarea asíncrona periódica desacoplada que audita el catálogo SQLite.

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker Daemon
    participant O_RPC as Orquestador (gRPC Service)
    participant DB as SQLite (Catálogo de Metadatos)
    participant FD as FailureDetector (Background Task)

    Note over W,O_RPC: 1. Operación Normal (Latidos periódicos cada 3s)
    W->>O_RPC: SendHeartbeat(node_id, status=HEALTHY, metrics)
    O_RPC->>DB: INSERT ... ON CONFLICT(node_id) DO UPDATE last_heartbeat_at = NOW(), status='HEALTHY'
    O_RPC-->>W: HeartbeatResponse(ack=true)

    Note over W: 2. Incidente (Caída de red, kernel panic o reinicio físico)
    Note over W: Deja de emitir latidos gRPC

    Note over FD,DB: 3. Ciclo de Auditoría (cada 3 segundos)
    FD->>DB: find_expired_nodes(timeout_secs=10)
    DB-->>FD: Lista de nodos con last_heartbeat_at < NOW() - 10s
    
    alt Se detectan nodos inactivos
        Note over FD: Alerta en logs: tracing::warn!(node_id, address)
        FD->>DB: UPDATE nodes SET status = 'OFFLINE' WHERE node_id = X
    end

    Note over W,O_RPC: 4. Reanudación / Recuperación Automática
    Note over W: Worker reconecta tras recuperarse del incidente
    W->>O_RPC: SendHeartbeat(node_id, status=HEALTHY, metrics)
    O_RPC->>DB: UPDATE nodes SET status = 'HEALTHY', last_heartbeat_at = NOW()
    O_RPC-->>W: HeartbeatResponse(ack=true)
    Note over DB: El nodo vuelve inmediatamente a estar disponible para colocación de bloques
```

---

## 5. Algoritmo de Colocación y Selección de Nodos Réplica (`PlacementEngine`)

El planificador de colocación selecciona los mejores nodos para distribuir las $R$ réplicas de un bloque, garantizando balanceo de carga proporcional y dispersión física de hardware (anti-afinidad).

```mermaid
flowchart TD
    A[Petición de Colocación: chunk_size, R réplicas, exclude_ids] --> B[1. Consulta DB: Nodos HEALTHY con latido < 10s]
    B --> C[2. Filtro de Capacidad y Exclusión]
    C -->|available >= chunk_size Y post-escritura >= 5% libre| D[3. Ordenamiento Proporcional]
    C -->|Espacio insuficiente o en exclude_ids| X[Descartar candidato]
    
    D -->|1º Criterio: Mayor ratio libre available / total<br/>2º Criterio: Desempate por mayor espacio absoluto| E[4. Filtro de Anti-Afinidad de Host]
    
    E -->|Host IP ya seleccionado en este chunk| Y[Saltar candidato para evitar mismo host físico]
    E -->|Host IP único| F[Seleccionar Nodo Candidato]
    
    F --> G{¿Se alcanzó R réplicas?}
    G -->|Sí| H[Retornar Vec<NodeInfo> para streaming]
    G -->|No, hay más candidatos| E
    G -->|No y se agotaron candidatos| I[Err: PlacementError::InsufficientHealthyNodes]
```

---

## 6. Pipeline de Subida de Archivos con Replicación Concurrente y Rollback Distribuido (`UploadPipeline`)

El pipeline de ingesta ([`crates/orchestrator/src/upload/pipeline.rs`](file:///home/jaguar/Dev/Unit-Drive/crates/orchestrator/src/upload/pipeline.rs)) gestiona la recepción vía HTTP `POST /api/v1/files/upload`, el particionado en chunks (ej. 64 MB), la selección de nodos réplica vía [`PlacementEngine`](file:///home/jaguar/Dev/Unit-Drive/crates/orchestrator/src/placement.rs), la transmisión en paralelo mediante gRPC hacia los workers y el commit o compensación transaccional.

```mermaid
sequenceDiagram
    autonumber
    actor Cliente as Cliente HTTP
    participant Axum as Orquestador (Axum / Handlers)
    participant Pipe as UploadPipeline
    participant Place as PlacementEngine
    participant DB as SQLite (Catálogo Metadatos)
    participant W1 as Worker 1 (gRPC)
    participant W2 as Worker 2 (gRPC)

    Cliente->>Axum: POST /api/v1/files/upload (multipart: path, file)
    Axum->>Pipe: process_upload(virtual_path, bytes)

    Note over Pipe,DB: 1. Resolución de Versión Lógica
    Pipe->>DB: SELECT id, current_version FROM files WHERE path = ?
    alt Archivo no existe
        Note over Pipe: Genera file_id (UUID v4), version = 1
    else Archivo existe
        Note over Pipe: Reutiliza file_id, version = current_version + 1
    end

    Note over Pipe: 2. Particionado en Chunks (ej. 64 MB) y Cálculo de Hashes
    loop Para cada chunk_index
        Pipe->>Place: select_nodes_for_chunk(chunk_size, replication_factor=2)
        Place-->>Pipe: [Worker 1, Worker 2]

        Note over Pipe,W2: 3. Streaming Concurrente de Chunks (gRPC StoreChunk)
        par Transmisión paralela hacia Worker 1 y Worker 2
            Pipe->>W1: StoreChunk(Metadata + Stream data 64KB chunks)
            Pipe->>W2: StoreChunk(Metadata + Stream data 64KB chunks)
        end
        W1-->>Pipe: StoreChunkResponse(success, sha256)
        W2-->>Pipe: StoreChunkResponse(success, sha256)
    end

    alt Todos los chunks y réplicas confirmados con éxito
        Note over Pipe,DB: 4. Transacción Atómica ACID en SQLite
        Pipe->>DB: BEGIN TRANSACTION
        Pipe->>DB: INSERT / UPDATE files (path, current_version, updated_at)
        Pipe->>DB: INSERT INTO file_versions (file_id, version, total_size_bytes, sha256)
        Pipe->>DB: INSERT INTO chunk_replicas (file_id, version, chunk_index, node_id, sha256, replica_index)
        Pipe->>DB: COMMIT
        Pipe-->>Axum: Ok(UploadResult)
        Axum-->>Cliente: 201 Created (JSON: file_id, version, total_size, sha256, chunks_count, replicas_count)

    else Fallo en algún worker (I/O, checksum mismatch, timeout o desconexión)
        Note over Pipe,W1: 5. Compensación y Rollback Distribuido
        Note over Pipe: Descarta la transacción de SQLite (no hay commit)
        par Purgado de bloques en workers que sí almacenaron
            Pipe-)W1: DeleteChunk(file_id, version, chunk_index)
            Pipe-)W2: DeleteChunk(file_id, version, chunk_index)
        end
        Pipe-->>Axum: Err(UploadError::WorkerStorage)
        Axum-->>Cliente: 502 Bad Gateway / 500 Internal Server Error
    end
```

---

## 7. Pipeline de Descarga y Reensamblado con Failover Dinámico (`DownloadPipeline`)

El pipeline de descarga ([`crates/orchestrator/src/download/pipeline.rs`](file:///home/jaguar/Dev/Unit-Drive/crates/orchestrator/src/download/pipeline.rs)) atiende solicitudes `GET /api/v1/files/download` y `GET /api/v1/files/{file_id}/download`, resolviendo la versión inmutable solicitada, orquestando la recuperación secuencial de fragmentos desde los nodos saludables y conmutando por failover automático e imperceptible hacia réplicas secundarias ante caídas de red o cortes de stream.

```mermaid
sequenceDiagram
    autonumber
    actor Cliente as Cliente HTTP
    participant Axum as Orquestador (Axum / Handlers)
    participant Pipe as DownloadPipeline
    participant DB as SQLite (Catálogo Metadatos)
    participant W1 as Worker Réplica Primaria
    participant W2 as Worker Réplica Secundaria

    Cliente->>Axum: GET /api/v1/files/{file_id}/download?version=1
    Axum->>Pipe: prepare_download(FileIdentifier::Id, version=1)

    Note over Pipe,DB: 1. Resolución de Metadatos y Versión
    Pipe->>DB: SELECT total_size, sha256 FROM file_versions WHERE file_id = ? AND version = ?
    Pipe->>DB: SELECT chunk_index, node_id, sha256 FROM chunk_replicas JOIN nodes WHERE status='HEALTHY'
    DB-->>Pipe: Lista ordenada de candidatos por chunk (menor ocupación primero)

    Pipe-->>Axum: Ok(DownloadMetadata, ReceiverStream)
    Axum-->>Cliente: 200 OK (Headers: Content-Disposition, Content-Length, X-DFS-Checksum, X-DFS-Version)

    Note over Pipe,Cliente: 2. Transmisión Secuencial de Fragmentos en Streaming
    loop Para cada chunk_index = 0..N-1
        Note over Pipe,W1: Intento con Réplica Primaria (Worker 1)
        Pipe->>W1: RetrieveChunk(file_id, version, chunk_index, offset=0)
        
        alt Worker 1 responde y corta el stream abruptamente o corrompe datos
            W1-->>Pipe: Fragmento 1 (64 KB) + [Desconexión de socket / Error Status]
            Note over Pipe: Detecta stream interrumpido o checksum mismatch
            Note over Pipe: Registra alerta: tracing::warn!("Fallo en worker 1, conmutando a réplica secundaria")
            
            Note over Pipe,W2: 3. Failover Dinámico Automático e Imperceptible
            Pipe->>W2: RetrieveChunk(file_id, version, chunk_index, offset=0)
            loop Fragmentos de 64 KB
                W2-->>Pipe: RetrieveChunkResponse(Data)
            end
            Note over Pipe: Valida SHA-256 acumulado del chunk == checksum registrado
            Pipe->>Cliente: Canaliza bytes verificados del bloque hacia el body HTTP
        else Worker 1 responde limpiamente
            loop Fragmentos de 64 KB
                W1-->>Pipe: RetrieveChunkResponse(Data)
            end
            Note over Pipe: Valida SHA-256 acumulado
            Pipe->>Cliente: Canaliza bytes verificados del bloque hacia el body HTTP
        end
    end

    Note over Pipe,Cliente: 4. Finalización limpia del stream HTTP al llegar al EOF
```

---

## 8. Pipeline de Borrado y Purga Distribuida con Tolerancia a Fallos (`DeletePipeline`)

El pipeline de eliminación ([`crates/orchestrator/src/delete/pipeline.rs`](file:///home/jaguar/Dev/Unit-Drive/crates/orchestrator/src/delete/pipeline.rs)) coordina el borrado de versiones específicas o archivos completos, asegurando consistencia referencial estricta y delegando a la tabla `pending_purges` cualquier fragmento físico alojado en nodos temporalmente inaccesibles o desconectados.

```mermaid
sequenceDiagram
    autonumber
    actor Cliente as Cliente HTTP
    participant Axum as Orquestador (Axum / Handlers)
    participant Pipe as DeletePipeline
    participant DB as SQLite (Catálogo Metadatos)
    participant W1 as Worker 1 (HEALTHY)
    participant W2 as Worker 2 (OFFLINE / Caído)

    Cliente->>Axum: DELETE /api/v1/files/{file_id}?version=2
    Axum->>Pipe: process_delete(FileIdentifier::Id, version=Some(2))

    Note over Pipe,DB: 1. Validación de Existencia y Consulta de Réplicas
    Pipe->>DB: SELECT current_version FROM files WHERE file_id = ?
    Pipe->>DB: SELECT node_id, chunk_index, network_address FROM chunk_replicas WHERE version = 2
    DB-->>Pipe: Réplica en W1 y Réplica en W2

    Note over Pipe,W2: 2. Despacho Concurrente de Órdenes DeleteChunk
    par Purga paralela en Workers
        Pipe->>W1: DeleteChunk(file_id, version=2, chunk_index=0)
        W1-->>Pipe: DeleteChunkResponse(success=true)
    and Intento de conexión con W2
        Pipe->>W2: DeleteChunk(file_id, version=2, chunk_index=0)
        Note over Pipe,W2: Conexión rechazada / Timeout / Worker OFFLINE
        Pipe-->>Pipe: Captura error y encola en pending_purges_list
    end

    Note over Pipe,DB: 3. Transacción ACID en SQLite
    Pipe->>DB: BEGIN TRANSACTION
    alt Hay réplicas inaccesibles
        Pipe->>DB: INSERT INTO pending_purges (node_id='worker-2', file_id, version=2, chunk_index=0)
    end
    
    alt Se borró versión específica (version = 2)
        Pipe->>DB: DELETE FROM file_versions WHERE file_id = ? AND version_number = 2 (Cascada en chunk_replicas)
        Pipe->>DB: SELECT MAX(version_number) FROM file_versions WHERE file_id = ?
        alt Quedan versiones anteriores (ej. version 1)
            Pipe->>DB: UPDATE files SET current_version = 1 WHERE file_id = ?
        else No quedan versiones
            Pipe->>DB: DELETE FROM files WHERE file_id = ?
        end
    else Borrado total (version = None)
        Pipe->>DB: DELETE FROM files WHERE file_id = ? (Cascada completa a versiones y réplicas)
    end
    Pipe->>DB: COMMIT

    Pipe-->>Axum: Ok(DeleteResult { file_deleted, remaining_version, purged_chunks: 1, pending_purges: 1 })
    Axum-->>Cliente: 200 OK (JSON DeleteResult sin bloqueo ni errores 500)
```

---

## 9. Motor de Auto-Recuperación y Reconciliador de Réplicas (`ReconciliationEngine`)

El reconciliador ([`crates/orchestrator/src/reconciliation.rs`](file:///home/jaguar/Dev/Unit-Drive/crates/orchestrator/src/reconciliation.rs)) opera como una tarea periódica en segundo plano (`tokio::spawn`) con cadencia configurable (`DFS_RECONCILIATION_INTERVAL_SECS`, por defecto 15 segundos). Ejecuta dos fases esenciales de auditoría y saneamiento distribuido:

1. **Auto-Recuperación de Sub-Replicación (Self-Healing):** Localiza chunks pertenecientes a archivos vivos cuya cantidad de réplicas en nodos `HEALTHY` sea menor que el factor objetivo `DFS_REPLICATION_FACTOR`. El orquestador actúa como puente sin requerir comunicación inter-worker directa: lee el bloque en streaming (`RetrieveChunk`) desde un worker sano donante, selecciona un nuevo worker destino sano mediante `PlacementEngine` (excluyendo los nodos que ya albergan réplicas), transmite el bloque (`StoreChunk`), y registra la nueva réplica en `chunk_replicas` con estado `COMMITTED`.
2. **Drenado de Purgas Pendientes (`pending_purges`):** Identifica órdenes de eliminación física encoladas para workers que estuvieron desconectados u `OFFLINE` pero que han regresado a estado `HEALTHY`. Despacha las llamadas gRPC `DeleteChunk` correspondientes y elimina las filas procesadas de la tabla.

```mermaid
sequenceDiagram
    autonumber
    participant Rec as ReconciliationEngine (Tick Periódico)
    participant DB as SQLite (Metadatos)
    participant PE as PlacementEngine
    participant W1 as Worker 1 (Donante HEALTHY)
    participant W2 as Worker 2 (OFFLINE)
    participant W3 as Worker 3 (Destino HEALTHY)

    Note over Rec: Fase 1: Detección y Self-Healing de Sub-Replicación
    Rec->>DB: SELECT chunk_index, sha256 FROM chunk_replicas cr JOIN nodes n ... GROUP BY chunk HAVING healthy_count < REPLICATION_FACTOR
    DB-->>Rec: Bloque sub-replicado (W1=HEALTHY, W2=OFFLINE)
    Rec->>W1: gRPC RetrieveChunk(file_id, version, chunk_index)
    W1-->>Rec: Stream de Bytes (64 KB) + Validación SHA-256
    Rec->>PE: select_nodes_for_chunk(needed=1, size, exclude=[W1, W2])
    PE-->>Rec: Worker 3 (Host diverso, menor ocupación relativa)
    Rec->>W3: gRPC StoreChunk(Stream Metadata + Bytes)
    W3-->>Rec: StoreChunkResponse(success=true, verified_sha256)
    Rec->>DB: INSERT INTO chunk_replicas (file_id, version, chunk_index, node_id='W3', status='COMMITTED')

    Note over Rec: Fase 2: Drenado de Purgas Pendientes
    Rec->>DB: SELECT pp.id, pp.node_id, pp.file_id, pp.version, pp.chunk_index, n.network_address FROM pending_purges pp JOIN nodes n WHERE n.status = 'HEALTHY'
    DB-->>Rec: Purgas para workers reactivados
    loop Para cada purga con worker reactivado
        Rec->>W1: gRPC DeleteChunk(file_id, version, chunk_index)
        W1-->>Rec: DeleteChunkResponse(success=true)
        Rec->>DB: DELETE FROM pending_purges WHERE id = ?
    end
```

---

## 10. Auditoría de Inventario Físico y Auto-Remediación de Bloques Huérfanos / Corruptos (`ListStoredChunks`)

El auditor de inventario físico opera de forma **híbrida**:
1. **Periódico:** Cada intervalo configurable (`DFS_INVENTORY_AUDIT_INTERVAL_SECS`, default 60s), el orquestador audita todos los workers en estado `HEALTHY`.
2. **Por Evento (Reconexión):** Cuando un worker transiciona de `OFFLINE` a `HEALTHY` al recibir un latido `SendHeartbeat`, el orquestador marca `trigger_full_sync = true` en la respuesta y despacha inmediatamente en background una auditoría sobre el worker.

### Reglas de Saneamiento:
- **Bloques Huérfanos:** Fragmentos presentes físicamente en el disco del worker (leídos desde su archivo `.meta` compañero sin saturar I/O) que no existen en `chunk_replicas` para ese nodo. El orquestador envía de inmediato una llamada gRPC `DeleteChunk` al worker.
- **Bloques Corruptos:** Fragmentos cuyo hash SHA-256 reportado por el worker no coincide con el digest esperado en el catálogo. El orquestador elimina la réplica de `chunk_replicas`, envía `DeleteChunk` al worker dañado para purgar el bloque defectuoso, y el motor de Self-Healing re-replica el bloque desde un worker donante sano hacia otro nodo sano en el clúster.
- **Bloques Faltantes:** Fragmentos asignados en `chunk_replicas` que el worker ya no posee. El orquestador descarta la réplica de `chunk_replicas`, permitiendo que el Self-Healing restaure la redundancia requerida.

```mermaid
sequenceDiagram
    autonumber
    participant Rec as ReconciliationEngine
    participant DB as SQLite (chunk_replicas)
    participant W_Bad as Worker Dañado / Huérfano
    participant W_Good as Worker Donante Sano
    participant W_New as Worker Receptor Sano

    Note over Rec, W_Bad: Auditoría de Inventario Físico (Periódica o por Reconexión)
    Rec->>W_Bad: gRPC ListStoredChunks(file_id="")
    W_Bad-->>Rec: ListStoredChunksResponse([Chunk A (Corrupto), Chunk B (Huérfano)])
    Rec->>DB: SELECT file_id, version, chunk_index, sha256 FROM chunk_replicas WHERE node_id = 'W_Bad'
    DB-->>Rec: Registros oficiales para W_Bad

    Note over Rec, W_Bad: 1. Remediación de Bloque Huérfano
    Rec->>W_Bad: gRPC DeleteChunk(Chunk B)
    W_Bad-->>Rec: DeleteChunkResponse(success=true)

    Note over Rec, W_Bad: 2. Remediación de Bloque Corrupto
    Rec->>DB: DELETE FROM chunk_replicas WHERE node_id = 'W_Bad' AND chunk = A
    Rec->>W_Bad: gRPC DeleteChunk(Chunk A)
    W_Bad-->>Rec: DeleteChunkResponse(success=true)

    Note over Rec, W_New: 3. Auto-Recuperación Inmediata de Réplica (Self-Healing)
    Rec->>DB: SELECT chunks HAVING healthy_count < REPLICATION_FACTOR
    DB-->>Rec: Chunk A sub-replicado
    Rec->>W_Good: gRPC RetrieveChunk(Chunk A)
    W_Good-->>Rec: Stream de Bytes + SHA-256 válido
    Rec->>W_New: gRPC StoreChunk(Chunk A)
    W_New-->>Rec: StoreChunkResponse(success=true)
    Rec->>DB: INSERT INTO chunk_replicas (node_id = 'W_New', chunk = A, status = 'COMMITTED')
```

---

## 11. Bootstrapping y Descubrimiento del Clúster en Docker Compose

Al arrancar el entorno mediante `docker compose up -d`, los servicios inicializan de forma asíncrona y no bloqueante:

1. **`orchestrator`:** Inicia su pool SQLite en `/data/metadata.db`, ejecuta las migraciones embebidas, arranca el servidor HTTP REST en `:3000` y el servidor gRPC en `:50050`.
2. **`worker-1`, `worker-2`, `worker-3`:** Cada contenedor lee o genera su UUID persistente (`/storage/.node_id`), arranca su servidor gRPC local en `:50051` y comienza su loop desacoplado de Heartbeat con backoff hacia `http://orchestrator:50050`.
3. **Registro Automático:** Cada worker anuncia su nombre DNS en la red bridge (`worker-1:50051`, `worker-2:50051`, `worker-3:50051`) junto a su capacidad física. El orquestador registra a los nodos como `HEALTHY` en SQLite.
4. **Disponibilidad Inmediata:** El endpoint `GET /api/v1/cluster/status` transiciona automáticamente a `"HEALTHY"` y el clúster queda listo para recibir lecturas, escrituras y auto-recuperaciones concurrentes.

```mermaid
sequenceDiagram
    autonumber
    participant Docker as Docker Compose (dfs-net)
    participant O as Orchestrator (:3000 / :50050)
    participant DB as SQLite WAL (/data/metadata.db)
    participant W1 as Worker 1 (worker-1:50051)
    participant W2 as Worker 2 (worker-2:50051)
    participant W3 as Worker 3 (worker-3:50051)
    participant Client as Cliente HTTP / Dashboard

    Docker->>O: Iniciar contenedor dfs-orchestrator
    O->>DB: sqlx::migrate!("./migrations") -> Inicializa esquema
    O->>O: FailureDetector & ReconciliationEngine iniciados en background

    par Inicialización concurrente de Workers
        Docker->>W1: Iniciar dfs-worker-1
        W1->>W1: Carga o genera UUID inmutable (/storage/.node_id)
        W1->>O: gRPC SendHeartbeat(node_id, advertised_addr="worker-1:50051", total, avail)
        O->>DB: Upsert node_id="W1", status="HEALTHY"
        O-->>W1: HeartbeatResponse(acknowledged=true)
    and
        Docker->>W2: Iniciar dfs-worker-2
        W2->>W2: Carga o genera UUID inmutable (/storage/.node_id)
        W2->>O: gRPC SendHeartbeat(node_id, advertised_addr="worker-2:50051", total, avail)
        O->>DB: Upsert node_id="W2", status="HEALTHY"
        O-->>W2: HeartbeatResponse(acknowledged=true)
    and
        Docker->>W3: Iniciar dfs-worker-3
        W3->>W3: Carga o genera UUID inmutable (/storage/.node_id)
        W3->>O: gRPC SendHeartbeat(node_id, advertised_addr="worker-3:50051", total, avail)
        O->>DB: Upsert node_id="W3", status="HEALTHY"
        O-->>W3: HeartbeatResponse(acknowledged=true)
    end

    Client->>O: GET /api/v1/cluster/status
    O->>DB: Consulta nodos activos, capacidad agregada y catálogo
    O-->>Client: 200 OK {"cluster_health": "HEALTHY", "nodes": 3, ...}
```








