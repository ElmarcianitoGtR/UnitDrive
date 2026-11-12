use std::collections::HashMap;
use std::fmt;
use axum::body::Bytes;
use common::worker_service_client::WorkerServiceClient;
use common::{retrieve_chunk_response, RetrieveChunkRequest};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{error, info, warn};

/// Criterio de búsqueda para localizar un archivo lógico en el catálogo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileIdentifier {
    Id(String),
    Path(String),
}

/// Metadatos resueltos para la cabecera de descarga HTTP.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DownloadMetadata {
    pub file_id: String,
    pub virtual_path: String,
    pub version: u32,
    pub total_size_bytes: u64,
    pub sha256: String,
    pub filename: String,
}

/// Errores durante la resolución y descarga de archivos.
#[derive(Debug)]
pub enum DownloadError {
    FileNotFound(String),
    VersionNotFound(u32),
    NoHealthyReplicas { chunk_index: u32 },
    Database(sqlx::Error),
    WorkerRetrieval(String),
}

impl fmt::Display for DownloadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FileNotFound(id) => write!(f, "Archivo no encontrado: {}", id),
            Self::VersionNotFound(ver) => write!(f, "Versión {} no encontrada para el archivo", ver),
            Self::NoHealthyReplicas { chunk_index } => write!(
                f,
                "No hay réplicas saludables disponibles para el bloque {}",
                chunk_index
            ),
            Self::Database(err) => write!(f, "Error en base de datos de metadatos: {}", err),
            Self::WorkerRetrieval(err) => write!(f, "Fallo al recuperar bloque desde worker: {}", err),
        }
    }
}

impl std::error::Error for DownloadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(err) => Some(err),
            _ => None,
        }
    }
}

impl From<sqlx::Error> for DownloadError {
    fn from(err: sqlx::Error) -> Self {
        Self::Database(err)
    }
}

/// Información interna de réplica candidate para descarga.
#[derive(Debug, Clone)]
struct CandidateReplica {
    node_id: String,
    network_address: String,
    sha256_checksum: String,
    total_disk_bytes: i64,
    available_disk_bytes: i64,
}

/// Información agregada de un chunk y sus réplicas ordenadas por prioridad.
#[derive(Debug, Clone)]
struct ChunkPlan {
    chunk_index: u32,
    replicas: Vec<CandidateReplica>,
}

/// Pipeline de descarga: resolución de metadatos, selección de réplicas saludables,
/// failover dinámico ante fallos y streaming reactivo hacia Axum.
#[derive(Clone)]
pub struct DownloadPipeline {
    pool: SqlitePool,
}

impl DownloadPipeline {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Prepara la descarga: resuelve la versión, valida que todas las partes cuenten
    /// con réplicas activas y construye el stream de bytes para la respuesta HTTP.
    pub async fn prepare_download(
        &self,
        identifier: FileIdentifier,
        requested_version: Option<u32>,
    ) -> Result<
        (
            DownloadMetadata,
            ReceiverStream<Result<Bytes, std::io::Error>>,
        ),
        DownloadError,
    > {
        // 1. Localizar archivo lógico
        let (file_id, virtual_path, current_version): (String, String, i64) = match &identifier {
            FileIdentifier::Id(id) => sqlx::query_as(
                "SELECT file_id, virtual_path, current_version FROM files WHERE file_id = ?1;",
            )
            .bind(id)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| DownloadError::FileNotFound(id.clone()))?,

            FileIdentifier::Path(p) => sqlx::query_as(
                "SELECT file_id, virtual_path, current_version FROM files WHERE virtual_path = ?1;",
            )
            .bind(p)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| DownloadError::FileNotFound(p.clone()))?,
        };

        // 2. Resolver versión objetivo
        let target_version = requested_version.unwrap_or(current_version as u32);

        let (total_size_bytes, sha256_digest): (i64, String) = sqlx::query_as(
            r#"
            SELECT total_size_bytes, sha256_digest 
            FROM file_versions 
            WHERE file_id = ?1 AND version_number = ?2;
            "#,
        )
        .bind(&file_id)
        .bind(target_version)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(DownloadError::VersionNotFound(target_version))?;

        let filename = Self::extract_filename(&virtual_path);
        let metadata = DownloadMetadata {
            file_id: file_id.clone(),
            virtual_path: virtual_path.clone(),
            version: target_version,
            total_size_bytes: total_size_bytes as u64,
            sha256: sha256_digest,
            filename,
        };

        // 3. Obtener bloques requeridos y réplicas saludables
        let chunk_indices: Vec<i64> = sqlx::query_scalar(
            r#"
            SELECT DISTINCT chunk_index 
            FROM chunk_replicas 
            WHERE file_id = ?1 AND version_number = ?2 
            ORDER BY chunk_index ASC;
            "#,
        )
        .bind(&file_id)
        .bind(target_version)
        .fetch_all(&self.pool)
        .await?;

        // Consultar réplicas en nodos con status = 'HEALTHY'
        let rows: Vec<(i64, String, String, String, i64, i64)> = sqlx::query_as(
            r#"
            SELECT 
                cr.chunk_index,
                cr.node_id,
                cr.sha256_checksum,
                n.network_address,
                n.total_disk_bytes,
                n.available_disk_bytes
            FROM chunk_replicas cr
            JOIN nodes n ON cr.node_id = n.node_id
            WHERE cr.file_id = ?1 
              AND cr.version_number = ?2
              AND n.status = 'HEALTHY'
            ORDER BY cr.chunk_index ASC;
            "#,
        )
        .bind(&file_id)
        .bind(target_version)
        .fetch_all(&self.pool)
        .await?;

        let mut replicas_by_chunk: HashMap<u32, Vec<CandidateReplica>> = HashMap::new();
        for (chunk_idx, node_id, sha256, addr, total_disk, avail_disk) in rows {
            replicas_by_chunk
                .entry(chunk_idx as u32)
                .or_default()
                .push(CandidateReplica {
                    node_id,
                    network_address: addr,
                    sha256_checksum: sha256,
                    total_disk_bytes: total_disk,
                    available_disk_bytes: avail_disk,
                });
        }

        let mut chunk_plans = Vec::new();
        for &chunk_idx_i64 in &chunk_indices {
            let chunk_idx = chunk_idx_i64 as u32;
            let mut candidates = replicas_by_chunk
                .remove(&chunk_idx)
                .unwrap_or_default();

            if candidates.is_empty() {
                return Err(DownloadError::NoHealthyReplicas {
                    chunk_index: chunk_idx,
                });
            }

            // Priorizar menor ocupación relativa (mayor ratio disponible) y desempate por espacio absoluto
            candidates.sort_by(|a, b| {
                let ratio_a = a.available_disk_bytes as f64 / (a.total_disk_bytes.max(1) as f64);
                let ratio_b = b.available_disk_bytes as f64 / (b.total_disk_bytes.max(1) as f64);
                ratio_b
                    .partial_cmp(&ratio_a)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| b.available_disk_bytes.cmp(&a.available_disk_bytes))
            });

            chunk_plans.push(ChunkPlan {
                chunk_index: chunk_idx,
                replicas: candidates,
            });
        }

        // 4. Crear canal de streaming y despachar tarea asíncrona de reensamblado
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(16);
        let fid = file_id.clone();
        let ver = target_version;

        tokio::spawn(async move {
            for plan in chunk_plans {
                let mut chunk_succeeded = false;
                let mut last_error = String::new();

                for replica in &plan.replicas {
                    match Self::retrieve_chunk_from_worker(
                        &replica.network_address,
                        &fid,
                        ver,
                        plan.chunk_index,
                        &replica.sha256_checksum,
                    )
                    .await
                    {
                        Ok(data) => {
                            chunk_succeeded = true;
                            // Enviar datos hacia el stream HTTP
                            let bytes = Bytes::from(data);
                            if let Err(e) = tx.send(Ok(bytes)).await {
                                warn!(
                                    file_id = %fid,
                                    chunk_index = plan.chunk_index,
                                    "Cliente HTTP canceló o cerró la conexión: {}", e
                                );
                                return;
                            }
                            break;
                        }
                        Err(err) => {
                            warn!(
                                file_id = %fid,
                                version = ver,
                                chunk_index = plan.chunk_index,
                                node_id = %replica.node_id,
                                worker_addr = %replica.network_address,
                                error = %err,
                                "Fallo en réplica de almacenamiento; intentando réplica alternativa mediante failover dinámico"
                            );
                            last_error = err;
                        }
                    }
                }

                if !chunk_succeeded {
                    error!(
                        file_id = %fid,
                        version = ver,
                        chunk_index = plan.chunk_index,
                        last_error = %last_error,
                        "Todas las réplicas del chunk fallaron o están corruptas; abortando stream de descarga"
                    );
                    let io_err = std::io::Error::new(
                        std::io::ErrorKind::ConnectionReset,
                        format!(
                            "Todas las réplicas del bloque {} fallaron: {}",
                            plan.chunk_index, last_error
                        ),
                    );
                    let _ = tx.send(Err(io_err)).await;
                    return;
                }
            }

            info!(
                file_id = %fid,
                version = ver,
                "Transmisión completa del archivo finalizada con éxito hacia el cliente HTTP"
            );
        });

        Ok((metadata, ReceiverStream::new(rx)))
    }

    /// Conecta con un worker y recupera un bloque completo en streaming gRPC, validando
    /// la integridad del hash SHA-256 reportado contra el registro en el catálogo.
    async fn retrieve_chunk_from_worker(
        worker_addr: &str,
        file_id: &str,
        version: u32,
        chunk_index: u32,
        expected_sha256: &str,
    ) -> Result<Vec<u8>, String> {
        let endpoint = if worker_addr.starts_with("http://") || worker_addr.starts_with("https://") {
            worker_addr.to_string()
        } else {
            format!("http://{}", worker_addr)
        };

        let mut client = WorkerServiceClient::connect(endpoint)
            .await
            .map_err(|e| format!("Conexión gRPC fallida con worker {}: {}", worker_addr, e))?;

        let req = RetrieveChunkRequest {
            file_id: file_id.to_string(),
            version,
            chunk_index,
            offset: 0,
        };

        let mut stream = client
            .retrieve_chunk(req)
            .await
            .map_err(|e| format!("Error en RPC retrieve_chunk hacia {}: {}", worker_addr, e))?
            .into_inner();

        let mut buffer = Vec::new();
        let mut expected_size: Option<u64> = None;

        while let Some(item) = stream
            .message()
            .await
            .map_err(|e| format!("Stream interrumpido desde worker {}: {}", worker_addr, e))?
        {
            match item.payload {
                Some(retrieve_chunk_response::Payload::Metadata(meta)) => {
                    expected_size = Some(meta.total_chunk_size);
                }
                Some(retrieve_chunk_response::Payload::Data(bytes)) => {
                    buffer.extend_from_slice(&bytes);
                }
                None => {}
            }
        }

        if let Some(expected_sz) = expected_size {
            if buffer.len() as u64 != expected_sz {
                return Err(format!(
                    "Worker {} transmitió tamaño incompleto: esperado={}, recibido={}",
                    worker_addr,
                    expected_sz,
                    buffer.len()
                ));
            }
        }

        // Verificación de integridad SHA-256
        let calculated_sha256 = hex::encode(Sha256::digest(&buffer));
        if !calculated_sha256.eq_ignore_ascii_case(expected_sha256) {
            return Err(format!(
                "Corrupción de datos detectada en worker {} para chunk {}: esperado={}, calculado={}",
                worker_addr, chunk_index, expected_sha256, calculated_sha256
            ));
        }

        Ok(buffer)
    }

    /// Deriva el nombre base del archivo para la cabecera `Content-Disposition`.
    pub fn extract_filename(virtual_path: &str) -> String {
        let clean = virtual_path.trim().trim_end_matches('/');
        clean
            .rsplit('/')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or("download.bin")
            .to_string()
    }
}
