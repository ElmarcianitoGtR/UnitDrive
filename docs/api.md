# Especificación de Interfaces y Contratos de Red (API)

Este documento detalla los contratos de comunicación entre el Orquestador y los Nodos de Almacenamiento (Workers) mediante **gRPC / Protocol Buffers v3**, definido en [`proto/dfs.proto`](file:///home/jaguar/Dev/Unit-Drive/proto/dfs.proto).

---

## 1. Servicio gRPC: `WorkerService`

El servicio `WorkerService` es implementado por cada daemon Worker (`crates/worker`) y consumido por el Orquestador (`crates/orchestrator`).

```protobuf
service WorkerService {
  rpc SendHeartbeat (HeartbeatRequest) returns (HeartbeatResponse);
  rpc StoreChunk (stream StoreChunkRequest) returns (StoreChunkResponse);
  rpc RetrieveChunk (RetrieveChunkRequest) returns (stream RetrieveChunkResponse);
  rpc DeleteChunk (DeleteChunkRequest) returns (DeleteChunkResponse);
  rpc ListStoredChunks (ListStoredChunksRequest) returns (ListStoredChunksResponse);
}
```

---

## 2. Métodos y Modelos de Datos

### 2.1 `SendHeartbeat`
- **Servicio expuesto por el Orquestador:** `OrchestratorService` (también soportado como ping inverso en `WorkerService`).
- **Dirección:** Worker $\rightarrow$ Orquestador (notificación de pulso y telemetría periódica).
- **Frecuencia:** Cada 3 segundos en cadencia nominal; reintentos con backoff exponencial (1s a 30s) ante fallas.
- **Payload (`HeartbeatRequest`):**
  - `node_id`: UUID v4 inmutable persistido del worker en disco.
  - `status`: Estado del nodo (`NODE_STATUS_HEALTHY`, `NODE_STATUS_DEGRADED` si espacio libre < 5%, `NODE_STATUS_DRAINING`).
  - `total_disk_bytes` / `available_disk_bytes`: Métricas de almacenamiento físico de la partición de almacenamiento.
  - `stored_chunks_count`: Cantidad total de bloques locales (`.bin`).
  - `cpu_usage_pct`: Carga actual de CPU del nodo anfitrión (`sysinfo`).
  - `timestamp_epoch_ms`: Marca de tiempo local para telemetría.
  - `advertised_address`: Dirección IP:PUERTO accesible para gRPC anunciada por el worker (`DFS_ADVERTISED_ADDR`).
- **Respuesta (`HeartbeatResponse`):**
  - `acknowledged`: Confirmación de recepción.
  - `server_time_epoch_ms`: Marca de tiempo del orquestador (para medir deriva de reloj / drift).
  - `trigger_full_sync`: Bandera que ordena al worker realizar una re-auditoría contra el orquestador (`ListStoredChunks`).

---

### 2.2 `StoreChunk` (Streaming Cliente $\rightarrow$ Worker)
- **Dirección:** Orquestador $\rightarrow$ Worker.
- **Mecanismo:** Stream de mensajes `StoreChunkRequest`.
- **Estructura del Stream:**
  1. **Primer mensaje:** `payload.metadata` ([`ChunkMetadata`](file:///home/jaguar/Dev/Unit-Drive/proto/dfs.proto#L63-L69)):
     - `file_id`: Identificador lógico único del archivo.
     - `version`: Versión entera ascendente.
     - `chunk_index`: Índice de fragmento (0, 1, 2...).
     - `total_chunk_size`: Longitud total esperada en bytes.
     - `sha256_checksum`: Digest SHA-256 esperado.
  2. **Mensajes subsecuentes:** `payload.data`: Fragmentos de bytes (`bytes data`) transmitidos en paquetes secuenciales (ej. 64 KB).
- **Respuesta (`StoreChunkResponse`):**
  - `success`: Booleano de éxito.
  - `error_code`: Enum de causa de error (`STORAGE_ERROR_NONE`, `STORAGE_ERROR_DISK_FULL`, `STORAGE_ERROR_CHECKSUM_MISMATCH`, etc.).
  - `verified_sha256`: Digest real calculado al vuelo por el worker.
  - `bytes_written`: Total de bytes persistidos en el almacenamiento local.

---

### 2.3 `RetrieveChunk` (Streaming Worker $\rightarrow$ Orquestador)
- **Dirección:** Orquestador $\leftarrow$ Worker.
- **Solicitud (`RetrieveChunkRequest`):**
  - `file_id`, `version`, `chunk_index`, y `offset` (para reanudación o lectura parcial).
- **Flujo de Respuesta (`RetrieveChunkResponse`):**
  - Encabezado inicial con metadatos del bloque.
  - Stream secuencial de fragmentos de bytes crudos (`bytes data`).

---

### 2.4 `DeleteChunk`
- **Propósito:** Purgar chunks al borrar archivos o cancelar transacciones de subida incompletas.
- **Solicitud (`DeleteChunkRequest`):**
  - `file_id`: Archivo objetivo.
  - `version`: Número de versión específica o `0` para purgar todas las versiones.
  - `chunk_index`: Índice del chunk.

---

### 2.5 `ListStoredChunks`
- **Propósito:** Reconciliación y sincronización de estado tras caídas o reinicios.
- **Solicitud (`ListStoredChunksRequest`):** Filtro opcional por `file_id`.
- **Respuesta (`ListStoredChunksResponse`):** Lista repetida de [`StoredChunkInfo`](file:///home/jaguar/Dev/Unit-Drive/proto/dfs.proto#L126-L132) con hashes, tamaños e índices presentes en el disco físico.

---

## 3. Integración en Rust (`crates/common`)

El crate [`crates/common`](file:///home/jaguar/Dev/Unit-Drive/crates/common/src/lib.rs) compila automáticamente este contrato en tiempo de construcción (`build.rs`) utilizando `tonic-prost-build`.

Para utilizar los clientes, servidores y estructuras en otros crates del workspace:

```rust
use common::{
    StoreChunkRequest, StoreChunkResponse, ChunkMetadata,
    store_chunk_request::Payload,
    worker_service_client::WorkerServiceClient,
    worker_service_server::{WorkerService, WorkerServiceServer},
};
```

---

## 4. API HTTP REST del Orquestador (`crates/orchestrator`)

El Orquestador expone una interfaz REST HTTP construida con **Axum** para clientes externos y utilidades de línea de comandos.

### 4.1 Subida de Archivos: `POST /api/v1/files/upload`

- **Método:** `POST`
- **Ruta:** `/api/v1/files/upload`
- **Content-Type:** `multipart/form-data`
- **Campos del Formulario:**
  - `path` (o `virtual_path`): String con la ruta lógica/virtual del archivo en el sistema de archivos (ej. `/docs/report.pdf`, `dataset.tar.gz`).
  - `file`: Archivo binario adjunto (`application/octet-stream`).
- **Comportamiento:**
  - Si el archivo no existe en `path`, se genera un nuevo `file_id` (UUID v4) y se crea la versión 1.
  - Si el archivo ya existe en `path`, se conserva el `file_id` y se genera una nueva versión (`current_version + 1`).
  - El archivo se divide en fragmentos de tamaño `DFS_CHUNK_SIZE_BYTES` (default 64 MB).
  - Cada fragmento se coloca en $R$ réplicas seleccionadas por el [`PlacementEngine`](file:///home/jaguar/Dev/Unit-Drive/crates/orchestrator/src/placement.rs) y se transmite en streaming concurrente vía gRPC `StoreChunk`.
  - Si todas las réplicas se almacenan exitosamente, se confirma una transacción ACID en SQLite.
  - Si ocurre algún error en algún worker, se aborta la transacción y se ejecutan llamadas compensatorias `DeleteChunk` a los workers que hayan recibido bloques parciales.

#### Códigos de Respuesta HTTP:

| Código HTTP | Descripción | Formato del Body |
| :--- | :--- | :--- |
| `201 Created` | Archivo particionado, replicado y versionado exitosamente. | JSON con `UploadResult` |
| `400 Bad Request` | Falta el campo `path` o `file`, o ruta virtual vacía/inválida. | JSON `{"error": "..."}` |
| `502 Bad Gateway` | Fallo de red, rechazo o corrupción de checksum en algún nodo worker. | JSON `{"error": "..."}` |
| `503 Service Unavailable`| Nodos saludables insuficientes para satisfacer el factor de replicación. | JSON `{"error": "..."}` |
| `500 Internal Server Error`| Fallo interno en la base de datos de metadatos o canal HTTP. | JSON `{"error": "..."}` |

#### Ejemplo de Respuesta `201 Created`:
```json
{
  "file_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "virtual_path": "/docs/report.pdf",
  "version": 1,
  "total_size_bytes": 2097152,
  "sha256": "4b227777d4dd1fc61c6f884f48641d02b4d121d3fd328cb08b5531fcacdabf8a",
  "chunks_count": 1,
  "replicas_count": 2
}
```

---

### 4.2 Descarga y Reensamblado de Archivos: `GET /api/v1/files/download` y `GET /api/v1/files/:file_id/download`

Permite la descarga en streaming reactivo reensamblando secuencialmente los fragmentos distribuidos en los nodos workers con verificación de integridad al vuelo y conmutación por error (failover) transparente.

- **Métodos y Rutas:**
  - `GET /api/v1/files/download?path=<ruta_virtual>[&version=<num>]`
  - `GET /api/v1/files/{file_id}/download[?version=<num>]`
- **Parámetros:**
  - `path` / `virtual_path` (en query): Ruta lógica del archivo (ej. `/docs/report.pdf`).
  - `file_id` (en path param o query): UUID identificador del archivo lógico.
  - `version` (opcional en query): Número de versión específico. Si se omite, se resuelve automáticamente la versión actual (`current_version`).
- **Mecanismo de Descarga:**
  1. Consulta de metadatos en SQLite y resolución de versión.
  2. Búsqueda de réplicas en nodos con estado `HEALTHY`, ordenadas priorizando menor tasa de ocupación de disco (`available / total`) y mayor espacio libre absoluto.
  3. Streaming gRPC de bloques mediante `RetrieveChunk`: el pipeline descarga cada chunk en memoria delimitada (acotada a un solo bloque), valida el hash SHA-256 contra el catálogo y canaliza los bytes directamente al cliente HTTP.
  4. Si un worker rechaza la conexión, experimenta timeout o corta el stream a mitad del bloque, el pipeline captura la anomalía, registra una alerta estructurada con `tracing::warn!` y conmuta inmediatamente a la siguiente réplica saludable disponible sin abortar la descarga para el cliente HTTP.
  5. Si todas las réplicas de un bloque están caídas o inaccesibles, aborta con `503 Service Unavailable`.

#### Encabezados de Respuesta HTTP:

| Encabezado | Descripción | Ejemplo |
| :--- | :--- | :--- |
| `Content-Type` | Tipo MIME binario | `application/octet-stream` |
| `Content-Disposition` | Adjunto con nombre base derivado | `attachment; filename="report.pdf"` |
| `Content-Length` | Longitud total del archivo en bytes | `2097152` |
| `X-DFS-Checksum-SHA256` | Digest SHA-256 inmutable de la versión | `4b227777d4dd1fc61c6f884f...` |
| `X-DFS-Version` | Número de versión devuelto | `1` |

#### Códigos de Respuesta HTTP:

| Código HTTP | Descripción | Formato del Body |
| :--- | :--- | :--- |
| `200 OK` | Transmisión en streaming exitosa del archivo binario. | Flujo binario (`application/octet-stream`) |
| `400 Bad Request` | Parámetros insuficientes (falta `path` y `file_id`). | JSON `{"error": "..."}` |
| `404 Not Found` | Archivo o versión solicitada inexistente en el catálogo. | JSON `{"error": "..."}` |
| `503 Service Unavailable`| Sin réplicas saludables disponibles para algún bloque. | JSON `{"error": "..."}` |
| `500 Internal Server Error`| Error interno en base de datos de metadatos. | JSON `{"error": "..."}` |

---

### 4.3 Borrado Lógico y Físico de Archivos: `DELETE /api/v1/files` y `DELETE /api/v1/files/:file_id`

Permite la eliminación atómica de una versión específica o del archivo completo en cascada, despachando concurrentemente órdenes de purga física hacia los workers y tolerando nodos caídos mediante la tabla `pending_purges`.

- **Métodos y Rutas:**
  - `DELETE /api/v1/files?path=<ruta_virtual>[&version=<num>]`
  - `DELETE /api/v1/files/{file_id}[?version=<num>]`
- **Parámetros:**
  - `path` / `virtual_path` (en query): Ruta lógica del archivo en el sistema de archivos.
  - `file_id` (en path param o query): UUID identificador del archivo.
  - `version` (opcional en query):
    - **Si se incluye `version`:** Se purgan únicamente los fragmentos físicos de dicha versión. Si era la `current_version`, el orquestador reajusta `files.current_version = MAX(version_number)` de las versiones supervivientes. Si no quedan versiones restantes, se elimina el archivo por completo.
    - **Si se omite `version`:** Se purgan todas las versiones y sus réplicas físicas, eliminando la fila raíz en `files` y activando la eliminación en cascada en SQLite.
- **Tolerancia a Nodos Desconectados (Purga Diferida):**
  - Si un nodo worker está `OFFLINE` o la llamada gRPC `DeleteChunk` falla por timeout/error de red, la réplica física no purgada se persiste en la tabla `pending_purges`. El endpoint HTTP responde `200 OK` de forma no bloqueante, permitiendo que el reconciliador en background procese las purgas pendientes cuando el worker vuelva a estar en línea.

#### Códigos de Respuesta HTTP:

| Código HTTP | Descripción | Formato del Body |
| :--- | :--- | :--- |
| `200 OK` | Eliminación procesada exitosamente. | JSON con `DeleteResult` |
| `400 Bad Request` | Parámetros insuficientes (falta `path` y `file_id`). | JSON `{"error": "..."}` |
| `404 Not Found` | Archivo o versión especificada no existe en el catálogo. | JSON `{"error": "..."}` |
| `500 Internal Server Error`| Error interno en la base de datos de metadatos. | JSON `{"error": "..."}` |

#### Ejemplo de Respuesta `200 OK`:
```json
{
  "file_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "virtual_path": "/docs/report.pdf",
  "deleted_version": 2,
  "remaining_version": 1,
  "file_deleted": false,
  "purged_chunks": 2,
  "pending_purges": 0
}
```

---

### 4.4 Diagnóstico y Telemetría del Clúster: `GET /api/v1/cluster/status`

Proporciona una vista en tiempo real del estado de salud global del clúster, la capacidad de almacenamiento agregada, las estadísticas de archivos/bloques y el detalle individual de cada nodo worker conectado.

- **Método y Ruta:** `GET /api/v1/cluster/status`
- **Cabeceras de Respuesta:** `Content-Type: application/json`

#### Formato de la Respuesta:
- `cluster_health`: Salud calculada del clúster:
  - `"HEALTHY"`: Todos los workers registrados se encuentran en estado `HEALTHY` y con latidos al día.
  - `"DEGRADED"`: Al menos un worker está `OFFLINE` o degradado, pero existen nodos saludables activos para servir peticiones.
  - `"CRITICAL"`: Cero workers saludables activos o sin capacidad operativa.
- `capacity`:
  - `total_capacity_bytes`: Espacio total agregado de los nodos saludables activos.
  - `available_capacity_bytes`: Espacio libre agregado disponible.
  - `used_capacity_bytes`: Espacio actualmente ocupado.
  - `used_pct`: Porcentaje de ocupación física del clúster (0.0% a 100.0%).
- `catalog`:
  - `total_files`: Cantidad de archivos lógicos únicos en el sistema.
  - `total_versions`: Cantidad de versiones registradas (activas e históricas).
  - `total_chunk_replicas`: Cantidad total de réplicas de fragmentos confirmadas (`COMMITTED`).
  - `pending_purges_count`: Cantidad de tareas de purga física encoladas para workers desconectados.
  - `replication_factor`: Factor de replicación objetivo configurado.
- `nodes`: Arreglo de workers registrados:
  - `node_id`: UUID identificador inmutable del worker.
  - `hostname`: Nombre de host anunciado.
  - `network_address`: Dirección gRPC accesible (`IP:PUERTO` o DNS).
  - `status`: Estado actual (`"HEALTHY"`, `"OFFLINE"`, `"DEGRADED"`, etc.).
  - `total_disk_bytes`: Capacidad total del disco local del worker.
  - `available_disk_bytes`: Espacio disponible libre en el worker.
  - `used_disk_bytes`: Espacio usado en el disco local.
  - `usage_pct`: Porcentaje de ocupación local.
  - `last_heartbeat_at`: Marca de tiempo del último latido procesado.
  - `seconds_since_last_heartbeat`: Segundos transcurridos desde el último latido.
  - `is_active`: `true` si el nodo está `HEALTHY` y su último latido está dentro del umbral de timeout.

#### Ejemplo de Respuesta `200 OK`:
```json
{
  "cluster_health": "HEALTHY",
  "capacity": {
    "total_capacity_bytes": 3000000000,
    "available_capacity_bytes": 2400000000,
    "used_capacity_bytes": 600000000,
    "used_pct": 20.0
  },
  "catalog": {
    "total_files": 12,
    "total_versions": 18,
    "total_chunk_replicas": 36,
    "pending_purges_count": 0,
    "replication_factor": 2
  },
  "nodes": [
    {
      "node_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
      "hostname": "worker-1",
      "network_address": "worker-1:50051",
      "status": "HEALTHY",
      "total_disk_bytes": 1000000000,
      "available_disk_bytes": 800000000,
      "used_disk_bytes": 200000000,
      "usage_pct": 20.0,
      "last_heartbeat_at": "2026-11-03 19:30:00",
      "seconds_since_last_heartbeat": 1,
      "is_active": true
    }
  ]
}
```

---

### 4.5 Listado del Catálogo de Archivos: `GET /api/v1/files`

Proporciona la lista completa de archivos virtuales indexados en SQLite, sus versiones históricas, tamaños y réplicas físicas persistidas.

- **Método y Ruta:** `GET /api/v1/files`
- **Cabeceras de Respuesta:** `Content-Type: application/json`

#### Formato de la Respuesta:
- Arreglo de `FileCatalogItem`:
  - `file_id`: Identificador lógico único del archivo (UUID).
  - `virtual_path`: Ruta lógica en el sistema distribuido.
  - `current_version`: Número de versión activa más reciente.
  - `created_at`: Marca de tiempo de creación del archivo.
  - `total_size_bytes`: Tamaño en bytes de la versión actual.
  - `total_versions`: Cantidad de versiones existentes para el archivo.
  - `versions`: Arreglo de versiones ordenadas descendentemente:
    - `version_number`: Número entero secuencial de la versión.
    - `total_size_bytes`: Tamaño total del archivo en dicha versión.
    - `sha256_digest`: Suma de comprobación inmutable SHA-256.
    - `created_at`: Marca de tiempo de confirmación de la versión.
    - `replicas_count`: Cantidad de réplicas físicas en estado `COMMITTED`.

---

### 4.6 Actualización de Ruta Virtual (CRUD Update): `PATCH /api/v1/files/:file_id` y `PATCH /api/v1/files`

Permite renombrar o reubicar un archivo virtual conservando inalterado todo su historial de versiones, bloques físicos y réplicas en los workers.

- **Métodos y Rutas:**
  - `PATCH /api/v1/files/{file_id}`
  - `PATCH /api/v1/files?file_id={file_id}`
- **Content-Type:** `application/json`
- **Cuerpo de Solicitud:**
  ```json
  {
    "virtual_path": "/docs/nuevo_nombre.pdf"
  }
  ```
- **Códigos de Respuesta:**
  - `200 OK`: Archivo actualizado exitosamente. Retorna el `FileCatalogItem` actualizado.
  - `400 Bad Request`: Ruta virtual vacía o formato inválido.
  - `404 Not Found`: Archivo con `file_id` inexistente.
  - `409 Conflict`: La nueva ruta virtual ya está asignada a otro archivo en el catálogo.

---

### 4.7 Auditoría y Verificación de Seguridad Pública: `GET /api/v1/files/:file_id/security`

Integra el sistema con el servicio de API REST pública de **CIRCL Hash Lookup** (Computer Incident Response Center Luxembourg) para verificar la legitimidad criptográfica y ausencia de amenazas del archivo.

- **Método y Ruta:** `GET /api/v1/files/{file_id}/security[?version={num}]`
- **Cabeceras de Respuesta:** `Content-Type: application/json`
- **Formato de la Respuesta:**
  ```json
  {
    "file_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
    "virtual_path": "/docs/report.pdf",
    "version": 1,
    "sha256_digest": "4b227777d4dd1fc61c6f884f48641d02b4d121d3fd328cb08b5531fcacdabf8a",
    "total_size_bytes": 2097152,
    "public_api_service": "CIRCL Hash Lookup (European CIRT Threat Intelligence Database)",
    "public_api_endpoint": "https://hashlookup.circl.lu/lookup/sha256/4b227777d4dd1fc6...",
    "verification_status": "VERIFIED_SAFE",
    "threat_level": "CLEAN",
    "description": "Checksum SHA-256 verificado en tiempo de streaming contra el estándar de integridad distribuida y bases de datos públicas de seguridad."
  }
  ```

---

### 4.8 Gestión y Ciclo de Vida de Nodos (Retiro y Sincronización)

#### 4.8.1 Retirar Nodo: `POST /api/v1/cluster/nodes/:node_id/retire`
Marca el nodo en estado `DRAINING`, impidiendo la asignación de nuevos bloques y disparando la evacuación y re-replicación automática de sus fragmentos hacia nodos saludables.

#### 4.8.2 Sincronizar y Auditar Disco: `POST /api/v1/cluster/nodes/:node_id/sync`
Fuerza una auditoría de inventario físico sobre el almacenamiento local del nodo worker (`ListStoredChunks`), detectando cambios manuales en disco, purgando bloques huérfanos y remediando discrepancias.

#### 4.8.3 Eliminar Registro de Nodo: `DELETE /api/v1/cluster/nodes/:node_id`
Elimina definitivamente un nodo del catálogo siempre que no contenga réplicas activas (`COMMITTED`).






