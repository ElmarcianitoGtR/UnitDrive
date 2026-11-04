use sqlx::SqlitePool;

/// Registro de nodo worker obtenido del catálogo de metadatos.
#[derive(Debug, Clone, sqlx::FromRow, PartialEq, Eq)]
pub struct NodeRecord {
    pub node_id: String,
    pub hostname: String,
    pub network_address: String,
    pub total_disk_bytes: i64,
    pub available_disk_bytes: i64,
    pub status: String,
    pub last_heartbeat_at: String,
    pub created_at: String,
}

/// Repositorio para la gestión y auditoría del estado de los nodos worker en SQLite.
#[derive(Debug, Clone)]
pub struct NodeRepository {
    pool: SqlitePool,
}

impl NodeRepository {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Referencia al pool de conexiones subyacente.
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// Registra un nuevo worker o actualiza su estado y telemetría ante un nuevo latido (Heartbeat).
    pub async fn upsert_node_heartbeat(
        &self,
        node_id: &str,
        hostname: &str,
        network_address: &str,
        total_disk_bytes: i64,
        available_disk_bytes: i64,
        status: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            INSERT INTO nodes (
                node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, CURRENT_TIMESTAMP
            )
            ON CONFLICT(node_id) DO UPDATE SET
                hostname = excluded.hostname,
                network_address = excluded.network_address,
                total_disk_bytes = excluded.total_disk_bytes,
                available_disk_bytes = excluded.available_disk_bytes,
                status = excluded.status,
                last_heartbeat_at = CURRENT_TIMESTAMP;
            "#,
        )
        .bind(node_id)
        .bind(hostname)
        .bind(network_address)
        .bind(total_disk_bytes)
        .bind(available_disk_bytes)
        .bind(status)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Obtiene la información de un nodo por su identificador único (UUID).
    pub async fn get_node(&self, node_id: &str) -> Result<Option<NodeRecord>, sqlx::Error> {
        let node = sqlx::query_as::<_, NodeRecord>(
            r#"
            SELECT node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at, created_at
            FROM nodes
            WHERE node_id = ?1;
            "#,
        )
        .bind(node_id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(node)
    }

    /// Consulta los nodos que se encuentran en estado HEALTHY y cuyo último latido
    /// esté dentro de la ventana de tiempo activa (ej. últimos 10 segundos).
    pub async fn get_active_nodes(
        &self,
        timeout_seconds: i64,
    ) -> Result<Vec<NodeRecord>, sqlx::Error> {
        let nodes = sqlx::query_as::<_, NodeRecord>(
            r#"
            SELECT node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at, created_at
            FROM nodes
            WHERE status = 'HEALTHY'
              AND last_heartbeat_at >= datetime('now', '-' || ?1 || ' seconds')
            ORDER BY available_disk_bytes DESC;
            "#,
        )
        .bind(timeout_seconds)
        .fetch_all(&self.pool)
        .await?;

        Ok(nodes)
    }

    /// Consulta los nodos activos que hayan superado el umbral de timeout sin reportar latidos.
    pub async fn find_expired_nodes(
        &self,
        timeout_seconds: i64,
    ) -> Result<Vec<NodeRecord>, sqlx::Error> {
        let nodes = sqlx::query_as::<_, NodeRecord>(
            r#"
            SELECT node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at, created_at
            FROM nodes
            WHERE status != 'OFFLINE'
              AND last_heartbeat_at < datetime('now', '-' || ?1 || ' seconds');
            "#,
        )
        .bind(timeout_seconds)
        .fetch_all(&self.pool)
        .await?;

        Ok(nodes)
    }

    /// Marca como OFFLINE aquellos nodos cuyo último latido haya superado el umbral de timeout.
    pub async fn mark_offline_nodes(&self, timeout_seconds: i64) -> Result<u64, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE nodes
            SET status = 'OFFLINE'
            WHERE status != 'OFFLINE'
              AND last_heartbeat_at < datetime('now', '-' || ?1 || ' seconds');
            "#,
        )
        .bind(timeout_seconds)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected())
    }

    /// Actualiza explícitamente el estado de un nodo (ej. 'DRAINING', 'OFFLINE', 'HEALTHY').
    pub async fn update_node_status(&self, node_id: &str, status: &str) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE nodes
            SET status = ?1
            WHERE node_id = ?2;
            "#,
        )
        .bind(status)
        .bind(node_id)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Elimina el registro de un nodo del catálogo.
    pub async fn delete_node(&self, node_id: &str) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            r#"
            DELETE FROM nodes
            WHERE node_id = ?1;
            "#,
        )
        .bind(node_id)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() > 0)
    }
}
