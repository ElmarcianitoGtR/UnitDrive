use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;

pub use crate::catalog_dto::{FileCatalogItem, FileVersionItem};

/// Nivel de salud operativa global del clúster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ClusterHealth {
    /// Todos los nodos registrados están saludables y respondiendo.
    Healthy,
    /// Al menos un nodo está OFFLINE o degradado, pero aún existen nodos saludables activos.
    Degraded,
    /// Cero nodos saludables activos o sin capacidad operativa.
    Critical,
}

/// Métricas agregadas de capacidad física de almacenamiento.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterCapacity {
    pub total_capacity_bytes: u64,
    pub available_capacity_bytes: u64,
    pub used_capacity_bytes: u64,
    pub used_pct: f64,
}

/// Conteo y estado de entidades en el catálogo central de metadatos.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogMetrics {
    pub total_files: u64,
    pub total_versions: u64,
    pub total_chunk_replicas: u64,
    pub pending_purges_count: u64,
    pub replication_factor: usize,
}

/// Telemetría y estado operativo individual de cada nodo worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeTelemetry {
    pub node_id: String,
    pub hostname: String,
    pub network_address: String,
    pub status: String,
    pub total_disk_bytes: u64,
    pub available_disk_bytes: u64,
    pub used_disk_bytes: u64,
    pub usage_pct: f64,
    pub last_heartbeat_at: String,
    pub seconds_since_last_heartbeat: i64,
    pub is_active: bool,
}

/// Payload estructurado retornado por el endpoint `GET /api/v1/cluster/status`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterStatusResponse {
    pub cluster_health: ClusterHealth,
    pub capacity: ClusterCapacity,
    pub catalog: CatalogMetrics,
    pub nodes: Vec<NodeTelemetry>,
}

/// Servicio de diagnóstico y telemetría global del clúster.
#[derive(Clone)]
pub struct ClusterService {
    pool: SqlitePool,
    replication_factor: usize,
    heartbeat_timeout_secs: i64,
}

impl ClusterService {
    pub fn new(pool: SqlitePool, replication_factor: usize, heartbeat_timeout_secs: i64) -> Self {
        Self {
            pool,
            replication_factor,
            heartbeat_timeout_secs,
        }
    }

    /// Consulta el estado actual de los nodos y el catálogo para construir el diagnóstico en tiempo real.
    pub async fn get_cluster_status(&self) -> Result<ClusterStatusResponse, sqlx::Error> {
        // 1. Consultar nodos con tiempo transcurrido desde el último latido
        let raw_nodes: Vec<(
            String,
            String,
            String,
            i64,
            i64,
            String,
            String,
            Option<i64>,
        )> = sqlx::query_as(
            r#"
            SELECT 
                node_id, 
                hostname, 
                network_address, 
                total_disk_bytes, 
                available_disk_bytes, 
                status, 
                last_heartbeat_at,
                MAX(0, CAST((strftime('%s', 'now') - strftime('%s', last_heartbeat_at)) AS INTEGER)) AS seconds_since_last_heartbeat
            FROM nodes
            ORDER BY hostname ASC, node_id ASC;
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        let mut nodes = Vec::with_capacity(raw_nodes.len());
        let mut healthy_active_count = 0;
        let mut total_cap_bytes: u64 = 0;
        let mut avail_cap_bytes: u64 = 0;

        for (node_id, hostname, network_address, total_d, avail_d, status, last_hb, secs_hb) in raw_nodes {
            let total_disk = total_d.max(0) as u64;
            let avail_disk = avail_d.max(0) as u64;
            let used_disk = total_disk.saturating_sub(avail_disk);
            let usage_pct = if total_disk > 0 {
                ((used_disk as f64 / total_disk as f64) * 100.0 * 100.0).round() / 100.0
            } else {
                0.0
            };

            let elapsed_secs = secs_hb.unwrap_or(0);
            let is_healthy_status = status.eq_ignore_ascii_case("HEALTHY");
            let is_recent = elapsed_secs <= self.heartbeat_timeout_secs;
            let is_active = is_healthy_status && is_recent;

            if is_active {
                healthy_active_count += 1;
                total_cap_bytes += total_disk;
                avail_cap_bytes += avail_disk;
            }

            nodes.push(NodeTelemetry {
                node_id,
                hostname,
                network_address,
                status,
                total_disk_bytes: total_disk,
                available_disk_bytes: avail_disk,
                used_disk_bytes: used_disk,
                usage_pct,
                last_heartbeat_at: last_hb,
                seconds_since_last_heartbeat: elapsed_secs,
                is_active,
            });
        }

        // 2. Determinar salud global del clúster
        let cluster_health = if nodes.is_empty() || healthy_active_count == 0 {
            ClusterHealth::Critical
        } else if healthy_active_count < nodes.len() {
            ClusterHealth::Degraded
        } else {
            ClusterHealth::Healthy
        };

        let used_cap_bytes = total_cap_bytes.saturating_sub(avail_cap_bytes);
        let used_pct = if total_cap_bytes > 0 {
            ((used_cap_bytes as f64 / total_cap_bytes as f64) * 100.0 * 100.0).round() / 100.0
        } else {
            0.0
        };

        let capacity = ClusterCapacity {
            total_capacity_bytes: total_cap_bytes,
            available_capacity_bytes: avail_cap_bytes,
            used_capacity_bytes: used_cap_bytes,
            used_pct,
        };

        // 3. Consultar métricas del catálogo de metadatos
        let (files_count, versions_count, replicas_count, purges_count): (i64, i64, i64, i64) = sqlx::query_as(
            r#"
            SELECT 
                (SELECT COUNT(*) FROM files) AS total_files,
                (SELECT COUNT(*) FROM file_versions) AS total_versions,
                (SELECT COUNT(*) FROM chunk_replicas WHERE status = 'COMMITTED') AS total_chunk_replicas,
                (SELECT COUNT(*) FROM pending_purges) AS pending_purges_count;
            "#,
        )
        .fetch_one(&self.pool)
        .await?;

        let catalog = CatalogMetrics {
            total_files: files_count.max(0) as u64,
            total_versions: versions_count.max(0) as u64,
            total_chunk_replicas: replicas_count.max(0) as u64,
            pending_purges_count: purges_count.max(0) as u64,
            replication_factor: self.replication_factor,
        };

        Ok(ClusterStatusResponse {
            cluster_health,
            capacity,
            catalog,
            nodes,
        })
    }

    /// Obtiene la lista completa de archivos en el catálogo junto con sus versiones e información de réplicas.
    pub async fn get_catalog_files(&self) -> Result<Vec<FileCatalogItem>, sqlx::Error> {
        let raw_files: Vec<(String, String, i64, String)> = sqlx::query_as(
            r#"
            SELECT file_id, virtual_path, current_version, created_at
            FROM files
            ORDER BY virtual_path ASC;
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        let mut catalog_files = Vec::with_capacity(raw_files.len());

        for (file_id, virtual_path, cur_ver, file_created_at) in raw_files {
            let raw_versions: Vec<(i64, i64, String, String)> = sqlx::query_as(
                r#"
                SELECT version_number, total_size_bytes, sha256_digest, created_at
                FROM file_versions
                WHERE file_id = ?
                ORDER BY version_number DESC;
                "#,
            )
            .bind(&file_id)
            .fetch_all(&self.pool)
            .await?;

            let mut versions = Vec::with_capacity(raw_versions.len());
            let mut latest_size = 0u64;

            for (ver_num, size_bytes, digest, ver_created_at) in raw_versions {
                let v_num = ver_num.max(0) as u32;
                let v_size = size_bytes.max(0) as u64;
                if v_num == (cur_ver as u32) {
                    latest_size = v_size;
                }

                let replicas_count: (i64,) = sqlx::query_as(
                    r#"
                    SELECT COUNT(*)
                    FROM chunk_replicas
                    WHERE file_id = ? AND version_number = ? AND status = 'COMMITTED';
                    "#,
                )
                .bind(&file_id)
                .bind(ver_num)
                .fetch_one(&self.pool)
                .await?;

                versions.push(FileVersionItem {
                    version_number: v_num,
                    total_size_bytes: v_size,
                    sha256_digest: digest,
                    created_at: ver_created_at,
                    replicas_count: replicas_count.0.max(0) as u32,
                });
            }

            if latest_size == 0 && !versions.is_empty() {
                latest_size = versions[0].total_size_bytes;
            }

            catalog_files.push(FileCatalogItem {
                file_id,
                virtual_path,
                current_version: cur_ver.max(1) as u32,
                created_at: file_created_at,
                total_size_bytes: latest_size,
                total_versions: versions.len() as u32,
                versions,
            });
        }

        Ok(catalog_files)
    }

    /// Obtiene los detalles de un archivo individual por su UUID.
    pub async fn get_catalog_file_by_id(
        &self,
        file_id: &str,
    ) -> Result<Option<FileCatalogItem>, sqlx::Error> {
        let raw_file: Option<(String, String, i64, String)> = sqlx::query_as(
            r#"
            SELECT file_id, virtual_path, current_version, created_at
            FROM files
            WHERE file_id = ?1;
            "#,
        )
        .bind(file_id)
        .fetch_optional(&self.pool)
        .await?;

        let (file_id, virtual_path, cur_ver, file_created_at) = match raw_file {
            Some(f) => f,
            None => return Ok(None),
        };

        let raw_versions: Vec<(i64, i64, String, String)> = sqlx::query_as(
            r#"
            SELECT version_number, total_size_bytes, sha256_digest, created_at
            FROM file_versions
            WHERE file_id = ?
            ORDER BY version_number DESC;
            "#,
        )
        .bind(&file_id)
        .fetch_all(&self.pool)
        .await?;

        let mut versions = Vec::with_capacity(raw_versions.len());
        let mut latest_size = 0u64;

        for (ver_num, size_bytes, digest, ver_created_at) in raw_versions {
            let v_num = ver_num.max(0) as u32;
            let v_size = size_bytes.max(0) as u64;
            if v_num == (cur_ver as u32) {
                latest_size = v_size;
            }

            let replicas_count: (i64,) = sqlx::query_as(
                r#"
                SELECT COUNT(*)
                FROM chunk_replicas
                WHERE file_id = ? AND version_number = ? AND status = 'COMMITTED';
                "#,
            )
            .bind(&file_id)
            .bind(ver_num)
            .fetch_one(&self.pool)
            .await?;

            versions.push(FileVersionItem {
                version_number: v_num,
                total_size_bytes: v_size,
                sha256_digest: digest,
                created_at: ver_created_at,
                replicas_count: replicas_count.0.max(0) as u32,
            });
        }

        if latest_size == 0 && !versions.is_empty() {
            latest_size = versions[0].total_size_bytes;
        }

        Ok(Some(FileCatalogItem {
            file_id,
            virtual_path,
            current_version: cur_ver.max(1) as u32,
            created_at: file_created_at,
            total_size_bytes: latest_size,
            total_versions: versions.len() as u32,
            versions,
        }))
    }

    /// Actualiza la ruta virtual (nombre/directorio) de un archivo registrado.
    pub async fn update_file_path(
        &self,
        file_id: &str,
        new_path: &str,
    ) -> Result<FileCatalogItem, UpdateFileError> {
        let trimmed = new_path.trim();
        if trimmed.is_empty() {
            return Err(UpdateFileError::InvalidPath(
                "La ruta virtual no puede estar vacía".into(),
            ));
        }
        let normalized_path = if trimmed.starts_with('/') {
            trimmed.to_string()
        } else {
            format!("/{}", trimmed)
        };

        // 1. Verificar si el archivo existe
        let existing: Option<(String,)> =
            sqlx::query_as("SELECT virtual_path FROM files WHERE file_id = ?1;")
                .bind(file_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(UpdateFileError::Database)?;

        if existing.is_none() {
            return Err(UpdateFileError::FileNotFound(file_id.to_string()));
        }

        // 2. Verificar colisión con otra ruta virtual
        let conflict: Option<(String,)> = sqlx::query_as(
            "SELECT file_id FROM files WHERE virtual_path = ?1 AND file_id != ?2;",
        )
        .bind(&normalized_path)
        .bind(file_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(UpdateFileError::Database)?;

        if conflict.is_some() {
            return Err(UpdateFileError::PathConflict(normalized_path));
        }

        // 3. Actualizar ruta virtual
        sqlx::query("UPDATE files SET virtual_path = ?1 WHERE file_id = ?2;")
            .bind(&normalized_path)
            .bind(file_id)
            .execute(&self.pool)
            .await
            .map_err(UpdateFileError::Database)?;

        // 4. Retornar archivo actualizado
        self.get_catalog_file_by_id(file_id)
            .await
            .map_err(UpdateFileError::Database)?
            .ok_or_else(|| UpdateFileError::FileNotFound(file_id.to_string()))
    }

    /// Marca un nodo como 'DRAINING' para que el plano de control no le asigne nuevos bloques
    /// y el reconciliador proceda a evacuar sus réplicas a otros nodos sanos.
    pub async fn retire_node(&self, node_id: &str) -> Result<NodeTelemetry, String> {
        let node_repo = crate::db::NodeRepository::new(self.pool.clone());
        let _ = node_repo
            .get_node(node_id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("Nodo {} no encontrado", node_id))?;

        node_repo
            .update_node_status(node_id, "DRAINING")
            .await
            .map_err(|e| e.to_string())?;

        let status = self.get_cluster_status().await.map_err(|e| e.to_string())?;
        status
            .nodes
            .into_iter()
            .find(|n| n.node_id == node_id)
            .ok_or_else(|| "Nodo no encontrado en telemetría".to_string())
    }

    /// Elimina el registro de un nodo del catálogo siempre que no contenga réplicas COMMITTED.
    pub async fn delete_node(&self, node_id: &str) -> Result<(), String> {
        let node_repo = crate::db::NodeRepository::new(self.pool.clone());
        let _ = node_repo
            .get_node(node_id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("Nodo {} no encontrado", node_id))?;

        let (replicas,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM chunk_replicas WHERE node_id = ?1 AND status = 'COMMITTED';",
        )
        .bind(node_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| e.to_string())?;

        if replicas > 0 {
            return Err(format!(
                "El nodo aún tiene {} réplicas activas. Retíralo (DRAINING) primero para que el sistema evacúe sus bloques.",
                replicas
            ));
        }

        node_repo
            .delete_node(node_id)
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}

/// Errores durante la actualización de metadatos de un archivo.
#[derive(Debug)]
pub enum UpdateFileError {
    FileNotFound(String),
    InvalidPath(String),
    PathConflict(String),
    Database(sqlx::Error),
}

impl std::fmt::Display for UpdateFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FileNotFound(id) => write!(f, "Archivo {} no encontrado", id),
            Self::InvalidPath(msg) => write!(f, "Ruta virtual inválida: {}", msg),
            Self::PathConflict(path) => {
                write!(f, "La ruta virtual '{}' ya está en uso por otro archivo", path)
            }
            Self::Database(e) => write!(f, "Error en base de datos: {}", e),
        }
    }
}

impl std::error::Error for UpdateFileError {}
