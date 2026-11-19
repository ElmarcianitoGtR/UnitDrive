use std::fmt;
use common::worker_service_client::WorkerServiceClient;
use common::DeleteChunkRequest;
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;
use tracing::{error, info, warn};

use crate::download::FileIdentifier;

/// Resultado de una operación de borrado distribuido.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeleteResult {
    pub file_id: String,
    pub virtual_path: String,
    pub deleted_version: Option<u32>,
    pub remaining_version: Option<u32>,
    pub file_deleted: bool,
    pub purged_chunks: usize,
    pub pending_purges: usize,
}

/// Errores durante la operación de borrado.
#[derive(Debug)]
pub enum DeleteError {
    FileNotFound(String),
    VersionNotFound(u32),
    Database(sqlx::Error),
}

impl fmt::Display for DeleteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FileNotFound(id) => write!(f, "Archivo no encontrado: {}", id),
            Self::VersionNotFound(ver) => write!(f, "Versión {} no encontrada para el archivo", ver),
            Self::Database(err) => write!(f, "Error en base de datos: {}", err),
        }
    }
}

impl std::error::Error for DeleteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(err) => Some(err),
            _ => None,
        }
    }
}

impl From<sqlx::Error> for DeleteError {
    fn from(err: sqlx::Error) -> Self {
        Self::Database(err)
    }
}

/// Datos de réplica para despachar órdenes de purga física.
#[derive(Debug, Clone)]
struct ReplicaToPurge {
    node_id: String,
    version: u32,
    chunk_index: u32,
    network_address: Option<String>,
}

/// Pipeline de borrado lógico y físico con tolerancia a nodos desconectados.
#[derive(Clone)]
pub struct DeletePipeline {
    pool: SqlitePool,
}

impl DeletePipeline {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Procesa la solicitud de borrado de una versión específica o del archivo completo.
    pub async fn process_delete(
        &self,
        identifier: FileIdentifier,
        target_version: Option<u32>,
    ) -> Result<DeleteResult, DeleteError> {
        // 1. Localizar archivo lógico
        let (file_id, virtual_path, current_version): (String, String, i64) = match &identifier {
            FileIdentifier::Id(id) => sqlx::query_as(
                "SELECT file_id, virtual_path, current_version FROM files WHERE file_id = ?1;",
            )
            .bind(id)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| DeleteError::FileNotFound(id.clone()))?,

            FileIdentifier::Path(p) => sqlx::query_as(
                "SELECT file_id, virtual_path, current_version FROM files WHERE virtual_path = ?1;",
            )
            .bind(p)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| DeleteError::FileNotFound(p.clone()))?,
        };

        // 2. Si se solicitó una versión específica, validar que exista
        if let Some(ver) = target_version {
            let exists: Option<i64> = sqlx::query_scalar(
                "SELECT version_number FROM file_versions WHERE file_id = ?1 AND version_number = ?2;",
            )
            .bind(&file_id)
            .bind(ver)
            .fetch_optional(&self.pool)
            .await?;

            if exists.is_none() {
                return Err(DeleteError::VersionNotFound(ver));
            }
        }

        // 3. Obtener todas las réplicas físicas que deben purgarse en los workers
        let replicas_to_purge = self
            .fetch_replicas_to_purge(&file_id, target_version)
            .await?;

        // 4. Despachar llamadas gRPC DeleteChunk de manera concurrente
        let mut delete_tasks = Vec::new();
        for replica in replicas_to_purge {
            let fid = file_id.clone();
            delete_tasks.push(tokio::spawn(async move {
                let res = if let Some(addr) = &replica.network_address {
                    Self::send_delete_chunk_to_worker(
                        addr,
                        &fid,
                        replica.version,
                        replica.chunk_index,
                    )
                    .await
                } else {
                    Err("El nodo no cuenta con dirección de red registrada".to_string())
                };
                (replica, res)
            }));
        }

        let mut purged_chunks = 0;
        let mut pending_purges_list = Vec::new();

        for task in delete_tasks {
            match task.await {
                Ok((_replica, Ok(()))) => {
                    purged_chunks += 1;
                }
                Ok((replica, Err(err))) => {
                    warn!(
                        node_id = %replica.node_id,
                        file_id = %file_id,
                        version = replica.version,
                        chunk_index = replica.chunk_index,
                        error = %err,
                        "Worker no alcanzable o falló al purgar bloque; encolando en pending_purges"
                    );
                    pending_purges_list.push(replica);
                }
                Err(e) => {
                    error!("Fallo en tarea asíncrona de purga: {}", e);
                }
            }
        }

        // 5. Aplicar cambios en SQLite dentro de una transacción atómica
        let mut tx = self.pool.begin().await?;

        // Persistir purgas pendientes para nodos desconectados
        for pending in &pending_purges_list {
            sqlx::query(
                r#"
                INSERT INTO pending_purges (node_id, file_id, version, chunk_index)
                VALUES (?1, ?2, ?3, ?4);
                "#,
            )
            .bind(&pending.node_id)
            .bind(&file_id)
            .bind(pending.version)
            .bind(pending.chunk_index)
            .execute(&mut *tx)
            .await?;
        }

        let mut remaining_version = None;
        let file_deleted;

        if let Some(ver) = target_version {
            // Eliminar versión específica (la eliminación en cascada de SQLite remueve chunk_replicas)
            sqlx::query(
                "DELETE FROM file_versions WHERE file_id = ?1 AND version_number = ?2;",
            )
            .bind(&file_id)
            .bind(ver)
            .execute(&mut *tx)
            .await?;

            // Consultar si quedan versiones supervivientes
            let max_ver: Option<i64> = sqlx::query_scalar(
                "SELECT MAX(version_number) FROM file_versions WHERE file_id = ?1;",
            )
            .bind(&file_id)
            .fetch_one(&mut *tx)
            .await?;

            match max_ver {
                Some(mv) => {
                    file_deleted = false;
                    remaining_version = Some(mv as u32);
                    // Si se borró la versión activa, reajustar current_version a la versión superviviente más alta
                    if current_version == ver as i64 {
                        sqlx::query(
                            "UPDATE files SET current_version = ?1 WHERE file_id = ?2;",
                        )
                        .bind(mv)
                        .bind(&file_id)
                        .execute(&mut *tx)
                        .await?;
                    }
                }
                None => {
                    // No quedan versiones: purgar el archivo raíz completamente
                    sqlx::query("DELETE FROM files WHERE file_id = ?1;")
                        .bind(&file_id)
                        .execute(&mut *tx)
                        .await?;
                    file_deleted = true;
                }
            }
        } else {
            // Borrado total: eliminar fila raíz en files (cascada en cascada a file_versions y chunk_replicas)
            sqlx::query("DELETE FROM files WHERE file_id = ?1;")
                .bind(&file_id)
                .execute(&mut *tx)
                .await?;
            file_deleted = true;
        }

        tx.commit().await?;

        info!(
            file_id = %file_id,
            path = %virtual_path,
            deleted_version = ?target_version,
            file_deleted,
            purged_chunks,
            pending_purges = pending_purges_list.len(),
            "Operación de borrado completada con éxito"
        );

        Ok(DeleteResult {
            file_id,
            virtual_path,
            deleted_version: target_version,
            remaining_version,
            file_deleted,
            purged_chunks,
            pending_purges: pending_purges_list.len(),
        })
    }

    /// Obtiene la lista de réplicas a purgar según la versión solicitada o todas las versiones.
    async fn fetch_replicas_to_purge(
        &self,
        file_id: &str,
        target_version: Option<u32>,
    ) -> Result<Vec<ReplicaToPurge>, sqlx::Error> {
        let rows: Vec<(String, i64, i64, Option<String>)> = if let Some(ver) = target_version {
            sqlx::query_as(
                r#"
                SELECT cr.node_id, cr.version_number, cr.chunk_index, n.network_address
                FROM chunk_replicas cr
                LEFT JOIN nodes n ON cr.node_id = n.node_id
                WHERE cr.file_id = ?1 AND cr.version_number = ?2;
                "#,
            )
            .bind(file_id)
            .bind(ver)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query_as(
                r#"
                SELECT cr.node_id, cr.version_number, cr.chunk_index, n.network_address
                FROM chunk_replicas cr
                LEFT JOIN nodes n ON cr.node_id = n.node_id
                WHERE cr.file_id = ?1;
                "#,
            )
            .bind(file_id)
            .fetch_all(&self.pool)
            .await?
        };

        let list = rows
            .into_iter()
            .map(|(node_id, ver, chunk_idx, network_addr)| ReplicaToPurge {
                node_id,
                version: ver as u32,
                chunk_index: chunk_idx as u32,
                network_address: network_addr,
            })
            .collect();

        Ok(list)
    }

    /// Envía la orden DeleteChunk hacia un worker vía gRPC.
    async fn send_delete_chunk_to_worker(
        worker_addr: &str,
        file_id: &str,
        version: u32,
        chunk_index: u32,
    ) -> Result<(), String> {
        let endpoint = if worker_addr.starts_with("http://") || worker_addr.starts_with("https://") {
            worker_addr.to_string()
        } else {
            format!("http://{}", worker_addr)
        };

        let mut client = WorkerServiceClient::connect(endpoint)
            .await
            .map_err(|e| format!("Fallo de conexión gRPC con {}: {}", worker_addr, e))?;

        let req = DeleteChunkRequest {
            file_id: file_id.to_string(),
            version,
            chunk_index,
        };

        let resp = client
            .delete_chunk(req)
            .await
            .map_err(|e| format!("Error en RPC delete_chunk: {}", e))?
            .into_inner();

        if !resp.success {
            return Err(format!("Worker reportó fallo en DeleteChunk: {}", resp.message));
        }

        Ok(())
    }
}
