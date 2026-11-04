-- ============================================================================
-- Migración 2: Tabla de Purgas Diferidas para Nodos Inaccesibles / Desconectados
-- ============================================================================

CREATE TABLE IF NOT EXISTS pending_purges (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    node_id TEXT NOT NULL,
    file_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    chunk_index INTEGER NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_pending_purges_node ON pending_purges(node_id);
