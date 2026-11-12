use std::fmt;
use std::sync::Arc;
use common::worker_service_client::WorkerServiceClient;
use common::{store_chunk_request, ChunkMetadata, DeleteChunkRequest, StoreChunkRequest};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::placement::{PlacementEngine, PlacementError};

/// Resultado estructurado de una operación de subida exitosa.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UploadResult {
    pub file_id: String,
    pub virtual_path: String,
    pub version: u32,
    pub total_size_bytes: u64,
    pub sha256: String,
    pub chunks_count: u32,
    pub replicas_count: usize,
}

/// Errores durante el procesamiento de la ingesta de archivos.
#[derive(Debug)]
pub enum UploadError {
    InvalidPath(String),
    Placement(PlacementError),
    WorkerStorage(String),
    Database(sqlx::Error),
    Io(String),
}

impl fmt::Display for UploadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPath(p) => write!(f, "Ruta virtual inválida: {}", p),
            Self::Placement(err) => write!(f, "Error en colocación de réplicas: {}", err),
            Self::WorkerStorage(err) => write!(f, "Fallo en nodo worker de almacenamiento: {}", err),
            Self::Database(err) => write!(f, "Error de base de datos en metadatos: {}", err),
            Self::Io(err) => write!(f, "Error de I/O en streaming: {}", err),
        }
    }
}

impl std::error::Error for UploadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Placement(err) => Some(err),
            Self::Database(err) => Some(err),
            _ => None,
        }
    }
}

impl From<PlacementError> for UploadError {
    fn from(err: PlacementError) -> Self {
        Self::Placement(err)
    }
}

impl From<sqlx::Error> for UploadError {
    fn from(err: sqlx::Error) -> Self {
        Self::Database(err)
    }
}

/// Pipeline de ingesta de archivos: particionamiento en chunks, invocación al
/// PlacementEngine, streaming gRPC concurrente a workers y commit atómico en SQLite.
pub struct UploadPipeline {
    pool: SqlitePool,
    placement_engine: Arc<PlacementEngine>,
    replication_factor: usize,
    chunk_size_bytes: usize,
}

impl UploadPipeline {
    pub fn new(pool: SqlitePool, placement_engine: Arc<PlacementEngine>) -> Self {
        Self {
            pool,
            placement_engine,
            replication_factor: 2,
            chunk_size_bytes: 64 * 1024 * 1024, // 64 MB
        }
    }

    pub fn with_config(
        pool: SqlitePool,
        placement_engine: Arc<PlacementEngine>,
        replication_factor: usize,
        chunk_size_bytes: usize,
    ) -> Self {
        Self {
            pool,
            placement_engine,
            replication_factor,
            chunk_size_bytes,
        }
    }

    /// Procesa la subida de un archivo:
    /// 1. Determina `file_id` y versionamiento atómico.
    /// 2. Fragmenta el payload en chunks de tamaño `chunk_size_bytes`.
    /// 3. Asigna $R$ workers y despacha en streaming gRPC los bloques en paralelo.
    /// 4. Si todas las réplicas responden con éxito, persiste la transacción en SQLite.
    /// 5. Si ocurre cualquier fallo, aborta la transacción y despacha DeleteChunk de compensación.
    pub async fn process_upload(
        &self,
        virtual_path: &str,
        data: &[u8],
    ) -> Result<UploadResult, UploadError> {
        let clean_path = virtual_path.trim();
        if clean_path.is_empty() || !clean_path.starts_with('/') {
            return Err(UploadError::InvalidPath(
                "La ruta virtual debe iniciar con '/' y no puede estar vacía".to_string(),
            ));
        }

        // 1. Determinar identidad lógica del archivo e incremento de versión
        let (file_id, version_number, is_new_file) = self.resolve_file_version(clean_path).await?;

        // Calcular digest SHA-256 total del archivo
        let total_sha256 = hex::encode(Sha256::digest(data));
        let total_size_bytes = data.len() as u64;

        // 2. Particionar en bloques
        let chunk_slices: Vec<&[u8]> = if data.is_empty() {
            vec![&[]]
        } else {
            data.chunks(self.chunk_size_bytes).collect()
        };

        let chunks_count = chunk_slices.len() as u32;

        // Vector para seguimiento de bloques confirmados para rollback de compensación
        let mut confirmed_replicas: Vec<(String, u32)> = Vec::new();
        // Vector para persistencia de metadatos en SQLite: (chunk_index, node_id, sha256)
        let mut replica_records: Vec<(u32, String, String)> = Vec::new();

        // 3. Procesar cada chunk secuencialmente
        for (chunk_idx_usize, &chunk_slice) in chunk_slices.iter().enumerate() {
            let chunk_index = chunk_idx_usize as u32;
            let chunk_sha256 = hex::encode(Sha256::digest(chunk_slice));

            // Seleccionar los R mejores nodos según el motor de colocación
            let target_nodes = match self
                .placement_engine
                .select_nodes_for_chunk(
                    self.replication_factor,
                    chunk_slice.len() as u64,
                    &[],
                )
                .await
            {
                Ok(nodes) => nodes,
                Err(err) => {
                    error!(
                        file_id = %file_id,
                        chunk_index,
                        error = %err,
                        "Fallo en selección de nodos para réplicas"
                    );
                    self.compensate_rollback(&file_id, version_number, &confirmed_replicas)
                        .await;
                    return Err(UploadError::Placement(err));
                }
            };

            // Despachar en streaming gRPC concurrente hacia todos los workers seleccionados
            let mut stream_tasks = Vec::with_capacity(target_nodes.len());
            for node in &target_nodes {
                let worker_addr = node.network_address.clone();
                let file_id_str = file_id.clone();
                let chunk_sha = chunk_sha256.clone();
                let bytes = chunk_slice.to_vec();

                stream_tasks.push(tokio::spawn(async move {
                    Self::stream_chunk_to_worker(
                        &worker_addr,
                        &file_id_str,
                        version_number,
                        chunk_index,
                        &bytes,
                        &chunk_sha,
                    )
                    .await
                }));
            }

            // Esperar confirmación de todas las réplicas del chunk
            let mut chunk_failed = false;
            let mut failure_reason = String::new();

            for (node, task) in target_nodes.iter().zip(stream_tasks) {
                match task.await {
                    Ok(Ok(())) => {
                        confirmed_replicas.push((node.network_address.clone(), chunk_index));
                        replica_records.push((
                            chunk_index,
                            node.node_id.clone(),
                            chunk_sha256.clone(),
                        ));
                    }
                    Ok(Err(err)) => {
                        chunk_failed = true;
                        failure_reason = err;
                        break;
                    }
                    Err(e) => {
                        chunk_failed = true;
                        failure_reason = format!("Task paniqued/aborted: {}", e);
                        break;
                    }
                }
            }

            if chunk_failed {
                warn!(
                    file_id = %file_id,
                    chunk_index,
                    reason = %failure_reason,
                    "Fallo durante la réplica de bloque; ejecutando compensación y rollback"
                );
                self.compensate_rollback(&file_id, version_number, &confirmed_replicas)
                    .await;
                return Err(UploadError::WorkerStorage(failure_reason));
            }
        }

        // 4. Commit transaccional atómico en SQLite
        let mut tx = self.pool.begin().await?;

        if is_new_file {
            sqlx::query(
                r#"
                INSERT INTO files (file_id, virtual_path, current_version)
                VALUES (?1, ?2, ?3);
                "#,
            )
            .bind(&file_id)
            .bind(clean_path)
            .bind(version_number)
            .execute(&mut *tx)
            .await?;
        } else {
            sqlx::query(
                r#"
                UPDATE files
                SET current_version = ?1
                WHERE file_id = ?2;
                "#,
            )
            .bind(version_number)
            .bind(&file_id)
            .execute(&mut *tx)
            .await?;
        }

        // Insertar registro inmutable de versión
        sqlx::query(
            r#"
            INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest)
            VALUES (?1, ?2, ?3, ?4);
            "#,
        )
        .bind(&file_id)
        .bind(version_number)
        .bind(total_size_bytes as i64)
        .bind(&total_sha256)
        .execute(&mut *tx)
        .await?;

        // Insertar réplicas asignadas
        for (chunk_idx, node_id, sha256) in replica_records {
            sqlx::query(
                r#"
                INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status)
                VALUES (?1, ?2, ?3, ?4, ?5, 'COMMITTED');
                "#,
            )
            .bind(&file_id)
            .bind(version_number)
            .bind(chunk_idx)
            .bind(&node_id)
            .bind(&sha256)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;

        info!(
            file_id = %file_id,
            path = %clean_path,
            version = version_number,
            bytes = total_size_bytes,
            sha256 = %total_sha256,
            "Archivo ingresado y persistido exitosamente con réplicas verificadas"
        );

        Ok(UploadResult {
            file_id,
            virtual_path: clean_path.to_string(),
            version: version_number,
            total_size_bytes,
            sha256: total_sha256,
            chunks_count,
            replicas_count: self.replication_factor,
        })
    }

    /// Resuelve si el archivo ya existe para incrementar su versión o generar un UUID nuevo.
    async fn resolve_file_version(
        &self,
        virtual_path: &str,
    ) -> Result<(String, u32, bool), UploadError> {
        let existing: Option<(String, i64)> = sqlx::query_as(
            "SELECT file_id, current_version FROM files WHERE virtual_path = ?1;",
        )
        .bind(virtual_path)
        .fetch_optional(&self.pool)
        .await?;

        match existing {
            Some((id, current_ver)) => Ok((id, (current_ver + 1) as u32, false)),
            None => Ok((Uuid::new_v4().to_string(), 1, true)),
        }
    }

    /// Transmite un bloque en streaming gRPC hacia un worker específico.
    async fn stream_chunk_to_worker(
        worker_addr: &str,
        file_id: &str,
        version: u32,
        chunk_index: u32,
        chunk_bytes: &[u8],
        chunk_sha256: &str,
    ) -> Result<(), String> {
        let mut client = WorkerServiceClient::connect(format!("http://{}", worker_addr))
            .await
            .map_err(|e| format!("Conexión gRPC rechazada por worker {}: {}", worker_addr, e))?;

        let (tx, rx) = tokio::sync::mpsc::channel(16);

        // 1. Mensaje inicial de metadatos
        let metadata_req = StoreChunkRequest {
            payload: Some(store_chunk_request::Payload::Metadata(ChunkMetadata {
                file_id: file_id.to_string(),
                version,
                chunk_index,
                total_chunk_size: chunk_bytes.len() as u64,
                sha256_checksum: chunk_sha256.to_string(),
            })),
        };

        tx.send(metadata_req)
            .await
            .map_err(|e| format!("Fallo al encolar metadatos en stream: {}", e))?;

        // 2. Transmisión de datos en bloques de 64 KB
        let chunk_data = chunk_bytes.to_vec();
        tokio::spawn(async move {
            for piece in chunk_data.chunks(64 * 1024) {
                let req = StoreChunkRequest {
                    payload: Some(store_chunk_request::Payload::Data(piece.to_vec())),
                };
                if tx.send(req).await.is_err() {
                    break;
                }
            }
        });

        // 3. Esperar confirmación
        let resp = client
            .store_chunk(ReceiverStream::new(rx))
            .await
            .map_err(|e| format!("Error en StoreChunk hacia {}: {}", worker_addr, e))?
            .into_inner();

        if !resp.success {
            return Err(format!(
                "Worker {} rechazó el chunk: (código={}) {}",
                worker_addr, resp.error_code, resp.message
            ));
        }

        if !resp.verified_sha256.eq_ignore_ascii_case(chunk_sha256) {
            return Err(format!(
                "Discrepancia de checksum reportada por {}: esperado={}, worker={}",
                worker_addr, chunk_sha256, resp.verified_sha256
            ));
        }

        Ok(())
    }

    /// Despacha solicitudes DeleteChunk de compensación a los workers que hayan
    /// recibido fragmentos en una sesión de subida abortada.
    async fn compensate_rollback(
        &self,
        file_id: &str,
        version: u32,
        confirmed_replicas: &[(String, u32)],
    ) {
        info!(
            file_id = %file_id,
            version,
            replicas = confirmed_replicas.len(),
            "Ejecutando compensación (DeleteChunk) para prevenir bloques huérfanos"
        );

        for (addr, chunk_idx) in confirmed_replicas {
            if let Ok(mut client) =
                WorkerServiceClient::connect(format!("http://{}", addr)).await
            {
                let _ = client
                    .delete_chunk(tonic::Request::new(DeleteChunkRequest {
                        file_id: file_id.to_string(),
                        version,
                        chunk_index: *chunk_idx,
                    }))
                    .await;
            }
        }
    }
}
