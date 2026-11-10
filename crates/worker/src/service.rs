use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use common::{
    retrieve_chunk_response, store_chunk_request,
    worker_service_server::WorkerService,
    ChunkMetadata, DeleteChunkRequest, DeleteChunkResponse,
    HeartbeatRequest, HeartbeatResponse, ListStoredChunksRequest,
    ListStoredChunksResponse, RetrieveChunkRequest, RetrieveChunkResponse,
    StorageErrorCode, StoreChunkRequest, StoreChunkResponse,
};
use tokio::io::AsyncReadExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{error, info, warn};

use crate::storage::{StorageEngine, StorageError, CHUNK_STREAM_BUFFER_SIZE};

/// Implementación del servicio gRPC `WorkerService` para el nodo de almacenamiento.
pub struct WorkerServiceImpl {
    storage: Arc<StorageEngine>,
    node_id: String,
}

impl WorkerServiceImpl {
    pub fn new(storage: Arc<StorageEngine>, node_id: impl Into<String>) -> Self {
        Self {
            storage,
            node_id: node_id.into(),
        }
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn storage(&self) -> &Arc<StorageEngine> {
        &self.storage
    }
}

#[tonic::async_trait]
impl WorkerService for WorkerServiceImpl {
    /// Responde a la señal periódica de disponibilidad y reporta métricas de disco locales.
    async fn send_heartbeat(
        &self,
        _request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let server_time_epoch_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        Ok(Response::new(HeartbeatResponse {
            acknowledged: true,
            server_time_epoch_ms,
            trigger_full_sync: false,
        }))
    }

    /// Recepción en streaming de un chunk de datos con cómputo de digest SHA-256 al vuelo.
    /// Si el hash no coincide o el stream se interrumpe, el archivo temporal se purga de inmediato.
    async fn store_chunk(
        &self,
        request: Request<Streaming<StoreChunkRequest>>,
    ) -> Result<Response<StoreChunkResponse>, Status> {
        let mut stream = request.into_inner();

        // 1. El primer mensaje del stream DEBE ser el encabezado de metadatos
        let first_msg = match stream.message().await {
            Ok(Some(msg)) => msg,
            Ok(None) => {
                return Ok(Response::new(StoreChunkResponse {
                    success: false,
                    error_code: StorageErrorCode::StorageErrorInvalidMetadata as i32,
                    message: "Stream de StoreChunk finalizó sin mensajes".into(),
                    verified_sha256: String::new(),
                    bytes_written: 0,
                }));
            }
            Err(e) => {
                return Err(Status::internal(format!(
                    "Error al recibir encabezado: {}",
                    e
                )));
            }
        };

        let metadata = match first_msg.payload {
            Some(store_chunk_request::Payload::Metadata(meta)) => meta,
            _ => {
                return Ok(Response::new(StoreChunkResponse {
                    success: false,
                    error_code: StorageErrorCode::StorageErrorInvalidMetadata as i32,
                    message: "El primer mensaje del stream debe contener ChunkMetadata".into(),
                    verified_sha256: String::new(),
                    bytes_written: 0,
                }));
            }
        };

        // 2. Iniciar sesión de almacenamiento protegida con RAII
        let mut session = match self
            .storage
            .create_upload_session(
                &metadata.file_id,
                metadata.version,
                metadata.chunk_index,
                metadata.sha256_checksum.clone(),
            )
            .await
        {
            Ok(s) => s,
            Err(err) => {
                error!("Fallo al crear sesión de upload: {}", err);
                return Ok(Response::new(StoreChunkResponse {
                    success: false,
                    error_code: StorageErrorCode::StorageErrorIoFailure as i32,
                    message: err.to_string(),
                    verified_sha256: String::new(),
                    bytes_written: 0,
                }));
            }
        };

        // 3. Procesar stream de paquetes de bytes
        while let Some(msg) = match stream.message().await {
            Ok(m) => m,
            Err(e) => {
                warn!("Stream interrumpido por error de transporte: {}", e);
                let _ = session.abort().await;
                return Err(Status::cancelled(format!("Stream interrumpido: {}", e)));
            }
        } {
            match msg.payload {
                Some(store_chunk_request::Payload::Data(bytes)) => {
                    if let Err(e) = session.write_bytes(&bytes).await {
                        error!("Fallo de I/O al escribir bytes en disco: {}", e);
                        let _ = session.abort().await;
                        return Ok(Response::new(StoreChunkResponse {
                            success: false,
                            error_code: StorageErrorCode::StorageErrorIoFailure as i32,
                            message: format!("Error de I/O en disco: {}", e),
                            verified_sha256: String::new(),
                            bytes_written: 0,
                        }));
                    }
                }
                Some(store_chunk_request::Payload::Metadata(_)) => {
                    warn!("Metadatos duplicados dentro del stream de datos");
                    let _ = session.abort().await;
                    return Ok(Response::new(StoreChunkResponse {
                        success: false,
                        error_code: StorageErrorCode::StorageErrorInvalidMetadata as i32,
                        message: "Metadatos inesperados en el stream de datos".into(),
                        verified_sha256: String::new(),
                        bytes_written: 0,
                    }));
                }
                None => {}
            }
        }

        // 4. Confirmar (commit): validación criptográfica y renombrado atómico
        match session.commit().await {
            Ok((verified_sha256, bytes_written)) => {
                info!(
                    file_id = %metadata.file_id,
                    version = metadata.version,
                    chunk_index = metadata.chunk_index,
                    bytes = bytes_written,
                    sha256 = %verified_sha256,
                    "Chunk almacenado y verificado exitosamente"
                );
                Ok(Response::new(StoreChunkResponse {
                    success: true,
                    error_code: StorageErrorCode::StorageErrorNone as i32,
                    message: "Chunk almacenado y verificado exitosamente".into(),
                    verified_sha256,
                    bytes_written,
                }))
            }
            Err(StorageError::ChecksumMismatch {
                expected,
                calculated,
            }) => {
                warn!(
                    file_id = %metadata.file_id,
                    version = metadata.version,
                    chunk_index = metadata.chunk_index,
                    expected = %expected,
                    calculated = %calculated,
                    "Disparidad de checksum: archivo temporal purgado"
                );
                Ok(Response::new(StoreChunkResponse {
                    success: false,
                    error_code: StorageErrorCode::StorageErrorChecksumMismatch as i32,
                    message: format!(
                        "Checksum mismatch: esperado={}, calculado={}",
                        expected, calculated
                    ),
                    verified_sha256: calculated,
                    bytes_written: 0,
                }))
            }
            Err(e) => {
                error!("Error al finalizar persistencia de chunk: {}", e);
                Ok(Response::new(StoreChunkResponse {
                    success: false,
                    error_code: StorageErrorCode::StorageErrorIoFailure as i32,
                    message: e.to_string(),
                    verified_sha256: String::new(),
                    bytes_written: 0,
                }))
            }
        }
    }

    type RetrieveChunkStream = ReceiverStream<Result<RetrieveChunkResponse, Status>>;

    /// Transmisión de salida de un chunk en fragmentos de 64 KB hacia el canal de streaming del cliente.
    async fn retrieve_chunk(
        &self,
        request: Request<RetrieveChunkRequest>,
    ) -> Result<Response<Self::RetrieveChunkStream>, Status> {
        let req = request.into_inner();

        let (mut file, total_size) = match self
            .storage
            .open_chunk_reader(&req.file_id, req.version, req.chunk_index, req.offset)
            .await
        {
            Ok(result) => result,
            Err(StorageError::NotFound(msg)) => {
                return Err(Status::not_found(format!("Bloque no encontrado: {}", msg)));
            }
            Err(StorageError::Io(err)) => {
                return Err(Status::internal(format!("Fallo de lectura en disco: {}", err)));
            }
            Err(err) => {
                return Err(Status::internal(err.to_string()));
            }
        };

        let (tx, rx) = tokio::sync::mpsc::channel(16);

        tokio::spawn(async move {
            // 1. Enviar encabezado con metadatos del bloque recuperado
            let header = RetrieveChunkResponse {
                payload: Some(retrieve_chunk_response::Payload::Metadata(ChunkMetadata {
                    file_id: req.file_id,
                    version: req.version,
                    chunk_index: req.chunk_index,
                    total_chunk_size: total_size,
                    sha256_checksum: String::new(),
                })),
            };

            if tx.send(Ok(header)).await.is_err() {
                return;
            }

            // 2. Transmisión secuencial en bloques de 64 KB
            let mut buf = vec![0u8; CHUNK_STREAM_BUFFER_SIZE];
            loop {
                match file.read(&mut buf).await {
                    Ok(0) => break, // EOF alcanzado
                    Ok(n) => {
                        let payload = RetrieveChunkResponse {
                            payload: Some(retrieve_chunk_response::Payload::Data(buf[..n].to_vec())),
                        };
                        if tx.send(Ok(payload)).await.is_err() {
                            break; // Canal de cliente cerrado
                        }
                    }
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::internal(format!(
                                "Error de I/O al transmitir chunk: {}",
                                e
                            ))))
                            .await;
                        break;
                    }
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    /// Eliminación física de bloques o carpetas de versiones.
    async fn delete_chunk(
        &self,
        request: Request<DeleteChunkRequest>,
    ) -> Result<Response<DeleteChunkResponse>, Status> {
        let req = request.into_inner();
        match self
            .storage
            .delete_chunk(&req.file_id, req.version, req.chunk_index)
            .await
        {
            Ok(count) => Ok(Response::new(DeleteChunkResponse {
                success: true,
                chunks_deleted: count,
                message: format!("{} chunks eliminados", count),
            })),
            Err(e) => Ok(Response::new(DeleteChunkResponse {
                success: false,
                chunks_deleted: 0,
                message: e.to_string(),
            })),
        }
    }

    /// Auditoría y reconciliación de bloques almacenados en el disco local.
    async fn list_stored_chunks(
        &self,
        request: Request<ListStoredChunksRequest>,
    ) -> Result<Response<ListStoredChunksResponse>, Status> {
        let req = request.into_inner();
        let filter = if req.file_id.is_empty() {
            None
        } else {
            Some(req.file_id.as_str())
        };

        match self.storage.list_stored_chunks(filter).await {
            Ok(chunks) => Ok(Response::new(ListStoredChunksResponse { chunks })),
            Err(e) => {
                error!("Error al listar chunks almacenados en el worker: {}", e);
                Err(Status::internal(format!(
                    "Fallo al auditar bloques en disco: {}",
                    e
                )))
            }
        }
    }
}

