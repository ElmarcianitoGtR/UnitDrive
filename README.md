# DFS-Rust (Distributed File System)

Sistema de Archivos Distribuido de alto rendimiento, tolerante a fallos y auto-recuperable (Self-Healing), diseñado en **Rust** bajo la arquitectura de separación estricta de planos de control y de datos (estilo Google File System / HDFS).

---

## 1. Topología del Clúster y Arquitectura General

```mermaid
graph TD
    Client[Cliente HTTP / Frontend / CLI] -->|HTTP REST / Upload & Download Streaming / Status :3000| ORQ[Orquestador - Plano de Control]
    
    subgraph Plano de Control
        ORQ <-->|WAL Mode / ACID| DB[(SQLite Metadata Catalog)]
        ORQ -->|Placement Engine| PE[Motor de Colocación & Anti-Afinidad]
        ORQ -->|Self-Healing & Audit| RE[Reconciliation Engine]
    end

    subgraph Red Privada Docker (dfs-net)
        ORQ <==>|gRPC :50050 & :50051| W1[(Worker 1)]
        ORQ <==>|gRPC :50050 & :50051| W2[(Worker 2)]
        ORQ <==>|gRPC :50050 & :50051| W3[(Worker 3)]
    end

    subgraph Almacenamiento Local (Content-Addressed)
        W1 --- D1[data/worker-1/chunks]
        W2 --- D2[data/worker-2/chunks]
        W3 --- D3[data/worker-3/chunks]
    end
```

---

## 2. Guía de Arranque Rápido en 60 Segundos

### Requisitos Previos
- [Docker](https://docs.docker.com/get-docker/) y [Docker Compose](https://docs.docker.com/compose/) instalados.
- (Opcional para desarrollo local sin Docker) Rust 1.80+ y Cargo.

### Despliegue del Clúster Completo
Para compilar y levantar el Orquestador junto a 3 Nodos Worker independientes:

```bash
# Construir imágenes optimizadas con cargo-chef y levantar el clúster en segundo plano
docker compose up --build -d
```

### Verificación del Clúster en Vivo
Consulta el endpoint de telemetría y diagnóstico en tiempo real:

```bash
curl -s http://localhost:3000/api/v1/cluster/status | jq .
```

Respuesta esperada:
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
    {
      "node_id": "...",
      "hostname": "worker-1",
      "network_address": "worker-1:50051",
      "status": "HEALTHY",
      "is_active": true
    },
    {
      "node_id": "...",
      "hostname": "worker-2",
      "network_address": "worker-2:50051",
      "status": "HEALTHY",
      "is_active": true
    },
    {
      "node_id": "...",
      "hostname": "worker-3",
      "network_address": "worker-3:50051",
      "status": "HEALTHY",
      "is_active": true
    }
  ]
}
```

---

## 3. Guía de Operaciones Básicas (Ejemplos cURL)

### 3.1 Subir un Archivo (Multipart Streaming Multi-Réplica)
```bash
curl -X POST http://localhost:3000/api/v1/files/upload \
  -F "path=/docs/ejemplo.txt" \
  -F "file=@./README.md"
```

### 3.2 Descargar un Archivo (Streaming con Failover Automático)
```bash
# Por ruta virtual:
curl -OJ http://localhost:3000/api/v1/files/download?path=/docs/ejemplo.txt

# O por UUID de archivo:
curl -OJ http://localhost:3000/api/v1/files/<file_id>/download
```

### 3.3 Eliminar un Archivo o Versión (con Purga Distribuida)
```bash
# Eliminar una versión específica:
curl -X DELETE "http://localhost:3000/api/v1/files?path=/docs/ejemplo.txt&version=1"

# Eliminar archivo completo en cascada:
curl -X DELETE "http://localhost:3000/api/v1/files?path=/docs/ejemplo.txt"
```

---

## 4. Prueba de Resiliencia y Auto-Recuperación (Self-Healing)

Para comprobar la tolerancia a fallos del sistema en caliente:

1. **Simular la caída física de un nodo:**
   ```bash
   docker compose stop worker-2
   ```
2. **Consultar el estado del clúster:**
   ```bash
   curl -s http://localhost:3000/api/v1/cluster/status | jq .cluster_health
   # Retornará "DEGRADED"
   ```
3. **Auto-Recuperación (Self-Healing):**
   El reconciliador del orquestador detectará en background que las réplicas alojadas en `worker-2` quedaron por debajo del factor configurado (`DFS_REPLICATION_FACTOR=2`) y re-replicará automáticamente los fragmentos desde `worker-1` hacia `worker-3`.
4. **Reincorporación del nodo caído:**
   ```bash
   docker compose start worker-2
   ```
   Al reconectarse, `worker-2` envía un latido, recibe la orden de sincronización (`trigger_full_sync = true`), el orquestador audita su inventario físico, purga cualquier bloque huérfano y el clúster retorna deterministamente a `"HEALTHY"`.

---

## 5. Mapeo de Puertos y Servicios Docker

| Servicio | Contenedor | Puerto Interno | Puerto Host | Protocolo | Propósito |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `orchestrator` | `dfs-orchestrator` | `3000` | `3000` | HTTP / REST | API de ingesta, descarga y diagnóstico |
| `orchestrator` | `dfs-orchestrator` | `50050` | `50050` | gRPC | Handshake y latidos de workers |
| `worker-1` | `dfs-worker-1` | `50051` | `50051` | gRPC | Storage Daemon (Nodo 1) |
| `worker-2` | `dfs-worker-2` | `50051` | `50052` | gRPC | Storage Daemon (Nodo 2) |
| `worker-3` | `dfs-worker-3` | `50051` | `50053` | gRPC | Storage Daemon (Nodo 3) |

---

## 6. Documentación Detallada
- [Arquitectura Conceptual y Componentes](docs/architecture.md)
- [Diagramas de Flujo y Secuencia Mermaid](docs/flows.md)
- [Especificación Completa de la API (REST y gRPC)](docs/api.md)
