use std::net::SocketAddr;
use std::sync::Arc;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::{
    store_chunk_request,
    worker_service_server::{WorkerService, WorkerServiceServer},
    DeleteChunkRequest, DeleteChunkResponse, HeartbeatRequest,
    HeartbeatResponse, ListStoredChunksRequest, ListStoredChunksResponse,
    RetrieveChunkRequest, RetrieveChunkResponse, StorageErrorCode,
    StoreChunkRequest, StoreChunkResponse,
};
use orchestrator::db::{init_db_pool, NodeRepository};
use orchestrator::placement::PlacementEngine;
use orchestrator::upload::{UploadPipeline, UploadResult};
use orchestrator::{
    create_http_router, AppState, ClusterService, DeletePipeline, DownloadPipeline,
};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Response, Status, Streaming};
use tower::ServiceExt;

/// Estado compartido del Mock Worker para inspeccionar llamadas recibidas.
#[derive(Clone, Default)]
struct MockWorkerState {
    stored_chunks: Arc<Mutex<Vec<(String, u32, u32, Vec<u8>, String)>>>,
    deleted_chunks: Arc<Mutex<Vec<(String, u32, u32)>>>,
    should_fail_store: Arc<Mutex<bool>>,
}

struct MockWorkerService {
    state: MockWorkerState,
}

#[tonic::async_trait]
impl WorkerService for MockWorkerService {
    async fn send_heartbeat(
        &self,
        _request: tonic::Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        Ok(Response::new(HeartbeatResponse {
            acknowledged: true,
            server_time_epoch_ms: 1000,
            trigger_full_sync: false,
        }))
    }

    async fn store_chunk(
        &self,
        request: tonic::Request<Streaming<StoreChunkRequest>>,
    ) -> Result<Response<StoreChunkResponse>, Status> {
        if *self.state.should_fail_store.lock().await {
            return Ok(Response::new(StoreChunkResponse {
                success: false,
                error_code: StorageErrorCode::StorageErrorIoFailure as i32,
                message: "Simulated I/O disk failure".to_string(),
                verified_sha256: String::new(),
                bytes_written: 0,
            }));
        }

        let mut stream = request.into_inner();
        let first_msg = stream
            .message()
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .expect("First message must be metadata");

        let meta = match first_msg.payload {
            Some(store_chunk_request::Payload::Metadata(m)) => m,
            _ => panic!("Expected metadata in first message"),
        };

        let mut data = Vec::new();
        while let Some(msg) = stream.message().await.map_err(|e| Status::internal(e.to_string()))? {
            if let Some(store_chunk_request::Payload::Data(bytes)) = msg.payload {
                data.extend_from_slice(&bytes);
            }
        }

        let calculated_sha256 = hex::encode(Sha256::digest(&data));
        self.state.stored_chunks.lock().await.push((
            meta.file_id,
            meta.version,
            meta.chunk_index,
            data.clone(),
            meta.sha256_checksum.clone(),
        ));

        Ok(Response::new(StoreChunkResponse {
            success: true,
            error_code: StorageErrorCode::StorageErrorNone as i32,
            message: "Stored successfully".to_string(),
            verified_sha256: calculated_sha256,
            bytes_written: data.len() as u64,
        }))
    }

    type RetrieveChunkStream = tokio_stream::wrappers::ReceiverStream<Result<RetrieveChunkResponse, Status>>;

    async fn retrieve_chunk(
        &self,
        _request: tonic::Request<RetrieveChunkRequest>,
    ) -> Result<Response<Self::RetrieveChunkStream>, Status> {
        Err(Status::unimplemented("Not needed for upload tests"))
    }

    async fn delete_chunk(
        &self,
        request: tonic::Request<DeleteChunkRequest>,
    ) -> Result<Response<DeleteChunkResponse>, Status> {
        let req = request.into_inner();
        self.state
            .deleted_chunks
            .lock()
            .await
            .push((req.file_id, req.version, req.chunk_index));

        Ok(Response::new(DeleteChunkResponse {
            success: true,
            chunks_deleted: 1,
            message: "Deleted".into(),
        }))
    }

    async fn list_stored_chunks(
        &self,
        _request: tonic::Request<ListStoredChunksRequest>,
    ) -> Result<Response<ListStoredChunksResponse>, Status> {
        Ok(Response::new(ListStoredChunksResponse {
            chunks: Vec::new(),
        }))
    }
}

async fn spawn_mock_worker(state: MockWorkerState) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let service = MockWorkerService { state };
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(WorkerServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("Mock worker server");
    });

    addr
}

/// Construye un cuerpo multipart válido (RFC 7578) con los campos `path` y `file`.
fn create_multipart_body(boundary: &str, path: &str, file_bytes: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();

    // Campo 'path'
    body.extend_from_slice(format!("--{}\r\n", boundary).as_bytes());
    body.extend_from_slice(b"Content-Disposition: form-data; name=\"path\"\r\n\r\n");
    body.extend_from_slice(path.as_bytes());
    body.extend_from_slice(b"\r\n");

    // Campo 'file'
    body.extend_from_slice(format!("--{}\r\n", boundary).as_bytes());
    body.extend_from_slice(b"Content-Disposition: form-data; name=\"file\"; filename=\"report.pdf\"\r\n");
    body.extend_from_slice(b"Content-Type: application/octet-stream\r\n\r\n");
    body.extend_from_slice(file_bytes);
    body.extend_from_slice(b"\r\n");

    // Fin de multipart
    body.extend_from_slice(format!("--{}--\r\n", boundary).as_bytes());
    body
}

#[tokio::test]
async fn test_happy_path_multi_replica_upload() {
    // 1. Levantar 2 Mock Workers gRPC
    let state1 = MockWorkerState::default();
    let addr1 = spawn_mock_worker(state1.clone()).await;

    let state2 = MockWorkerState::default();
    let addr2 = spawn_mock_worker(state2.clone()).await;

    // 2. Base de datos SQLite en memoria
    let pool = init_db_pool(Some("sqlite::memory:")).await.unwrap();
    let repo = Arc::new(NodeRepository::new(pool.clone()));

    // Registrar ambos workers como HEALTHY
    repo.upsert_node_heartbeat(
        "worker-01",
        "host-1",
        &addr1.to_string(),
        100_000_000_000,
        80_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    repo.upsert_node_heartbeat(
        "worker-02",
        "host-2",
        &addr2.to_string(),
        100_000_000_000,
        75_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    // 3. Configurar placement con anti-afinidad deshabilitada (ambos workers corren en 127.0.0.1 para pruebas)
    let placement = Arc::new(PlacementEngine::new(repo.clone()).with_options(10, false, 0.05));
    let pipeline = Arc::new(UploadPipeline::with_config(
        pool.clone(),
        placement,
        2,                  // Factor de replicación 2
        64 * 1024 * 1024,   // 64 MB chunk size
    ));

    let download_pipeline = Arc::new(DownloadPipeline::new(pool.clone()));
    let delete_pipeline = Arc::new(DeletePipeline::new(pool.clone()));
    let cluster_service = Arc::new(ClusterService::new(pool.clone(), 2, 10));
    let app = create_http_router(AppState::new(
        pipeline,
        download_pipeline,
        delete_pipeline,
        cluster_service,
    ));

    // 4. Generar payload de prueba de 2 MB
    let payload_size = 2 * 1024 * 1024;
    let sample_data: Vec<u8> = (0..payload_size).map(|i| (i % 251) as u8).collect();
    let expected_sha256 = hex::encode(Sha256::digest(&sample_data));

    let boundary = "---------------------------974767299852498929531610575";
    let body_bytes = create_multipart_body(boundary, "/docs/report.pdf", &sample_data);

    let request = Request::builder()
        .method("POST")
        .uri("/api/v1/files/upload")
        .header(
            "content-type",
            format!("multipart/form-data; boundary={}", boundary),
        )
        .body(Body::from(body_bytes))
        .unwrap();

    // 5. Enviar petición HTTP al router Axum
    let response = app.oneshot(request).await.expect("Llamada HTTP a endpoint de upload");

    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "El código de respuesta HTTP debe ser 201 Created"
    );

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let result: UploadResult = serde_json::from_slice(&body).expect("Deserialización de JSON de respuesta");

    assert_eq!(result.virtual_path, "/docs/report.pdf");
    assert_eq!(result.version, 1);
    assert_eq!(result.total_size_bytes, payload_size as u64);
    assert_eq!(result.sha256, expected_sha256);
    assert_eq!(result.chunks_count, 1);
    assert_eq!(result.replicas_count, 2);

    // 6. Verificar que AMBOS workers recibieron exactamente los 2 MB y el hash
    let stored1 = state1.stored_chunks.lock().await;
    assert_eq!(stored1.len(), 1, "Worker 1 debe haber recibido 1 chunk");
    assert_eq!(stored1[0].3.len(), payload_size);
    assert_eq!(stored1[0].4, expected_sha256);

    let stored2 = state2.stored_chunks.lock().await;
    assert_eq!(stored2.len(), 1, "Worker 2 debe haber recibido 1 chunk");
    assert_eq!(stored2[0].3.len(), payload_size);
    assert_eq!(stored2[0].4, expected_sha256);

    // 7. Comprobar consistencia en la base de datos de metadatos
    let file_row: (String, i64) = sqlx::query_as("SELECT file_id, current_version FROM files WHERE virtual_path = ?1;")
        .bind("/docs/report.pdf")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(file_row.0, result.file_id);
    assert_eq!(file_row.1, 1);

    let version_row: (i64, String) = sqlx::query_as("SELECT total_size_bytes, sha256_digest FROM file_versions WHERE file_id = ?1 AND version_number = 1;")
        .bind(&result.file_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version_row.0, payload_size as i64);
    assert_eq!(version_row.1, expected_sha256);

    let replicas_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM chunk_replicas WHERE file_id = ?1 AND version_number = 1 AND status = 'COMMITTED';")
        .bind(&result.file_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(replicas_count, 2, "Deben existir exactamente 2 registros de réplicas comprometidas");
}

#[tokio::test]
async fn test_worker_failure_and_rollback() {
    // 1. Worker 1 sano
    let state1 = MockWorkerState::default();
    let addr1 = spawn_mock_worker(state1.clone()).await;

    // 2. Worker 2 configurado para fallar deliberadamente
    let state2 = MockWorkerState::default();
    *state2.should_fail_store.lock().await = true;
    let addr2 = spawn_mock_worker(state2.clone()).await;

    let pool = init_db_pool(Some("sqlite::memory:")).await.unwrap();
    let repo = Arc::new(NodeRepository::new(pool.clone()));

    repo.upsert_node_heartbeat(
        "worker-01",
        "host-1",
        &addr1.to_string(),
        100_000_000_000,
        80_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    repo.upsert_node_heartbeat(
        "worker-02",
        "host-2",
        &addr2.to_string(),
        100_000_000_000,
        75_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    let placement = Arc::new(PlacementEngine::new(repo.clone()).with_options(10, false, 0.05));
    let pipeline = Arc::new(UploadPipeline::with_config(
        pool.clone(),
        placement,
        2,                  // Se requieren 2 réplicas
        64 * 1024 * 1024,
    ));

    let download_pipeline = Arc::new(DownloadPipeline::new(pool.clone()));
    let delete_pipeline = Arc::new(DeletePipeline::new(pool.clone()));
    let cluster_service = Arc::new(ClusterService::new(pool.clone(), 2, 10));
    let app = create_http_router(AppState::new(
        pipeline,
        download_pipeline,
        delete_pipeline,
        cluster_service,
    ));

    let sample_data = vec![42u8; 1024 * 1024]; // 1 MB
    let boundary = "---------------------------974767299852498929531610575";
    let body_bytes = create_multipart_body(boundary, "/docs/failed_upload.pdf", &sample_data);

    let request = Request::builder()
        .method("POST")
        .uri("/api/v1/files/upload")
        .header(
            "content-type",
            format!("multipart/form-data; boundary={}", boundary),
        )
        .body(Body::from(body_bytes))
        .unwrap();

    // 3. Ejecutar subida que debe fallar por rechazo en Worker 2
    let response = app.oneshot(request).await.unwrap();

    assert_eq!(
        response.status(),
        StatusCode::BAD_GATEWAY,
        "Debe responder 502 Bad Gateway ante fallo en worker"
    );

    // 4. Verificar ROLLBACK en base de datos: NO debe existir ninguna fila en file_versions ni chunk_replicas
    let versions_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM file_versions;")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        versions_count, 0,
        "No debe persistirse ninguna versión en caso de fallo (Rollback estricto)"
    );

    let replicas_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM chunk_replicas;")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        replicas_count, 0,
        "No debe quedar ninguna réplica huérfana en base de datos"
    );

    // 5. Verificar COMPENSACIÓN: Worker 1 debe haber recibido la orden DeleteChunk
    let deleted = state1.deleted_chunks.lock().await;
    assert_eq!(
        deleted.len(), 1,
        "Worker 1 debió recibir DeleteChunk para purgar el bloque huérfano"
    );
    assert_eq!(deleted[0].2, 0, "Chunk index purgado debe ser 0");
}
