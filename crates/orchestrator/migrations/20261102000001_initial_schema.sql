-- ============================================================================
-- Migración Inicial: Catálogo de Metadatos del Sistema de Archivos Distribuido
-- ============================================================================

-- 1. Registro de nodos de almacenamiento (Workers físicos o virtuales)
CREATE TABLE IF NOT EXISTS nodes (
    node_id TEXT PRIMARY KEY,
    hostname TEXT NOT NULL,
    network_address TEXT NOT NULL,
    total_disk_bytes INTEGER NOT NULL,
    available_disk_bytes INTEGER NOT NULL,
    status TEXT NOT NULL,                  -- 'HEALTHY', 'DEGRADED', 'OFFLINE'
    last_heartbeat_at TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. Archivos lógicos y espacio de nombres virtual
CREATE TABLE IF NOT EXISTS files (
    file_id TEXT PRIMARY KEY,
    virtual_path TEXT NOT NULL UNIQUE,
    current_version INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 3. Historial inmutable de versiones de archivo
CREATE TABLE IF NOT EXISTS file_versions (
    version_id INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id TEXT NOT NULL REFERENCES files(file_id) ON DELETE CASCADE,
    version_number INTEGER NOT NULL,
    total_size_bytes INTEGER NOT NULL,
    sha256_digest TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(file_id, version_number)
);

-- 4. Asignación física de bloques a nodos de almacenamiento
CREATE TABLE IF NOT EXISTS chunk_replicas (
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

-- Índices de consulta rápida
CREATE INDEX IF NOT EXISTS idx_nodes_status ON nodes(status);
CREATE INDEX IF NOT EXISTS idx_replicas_lookup ON chunk_replicas(file_id, version_number, chunk_index);
