use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use axum::http::{Request, StatusCode};
use common::{
    retrieve_chunk_response,
    worker_service_server::{WorkerService, WorkerServiceServer},
    ChunkMetadata, DeleteChunkRequest, DeleteChunkResponse, HeartbeatRequest,
    HeartbeatResponse, ListStoredChunksRequest, ListStoredChunksResponse,
    RetrieveChunkRequest, RetrieveChunkResponse, StoreChunkRequest, StoreChunkResponse,
};
use orchestrator::db::{init_db_pool, NodeRepository};
use orchestrator::delete::DeleteResult;
use orchestrator::placement::PlacementEngine;
use orchestrator::upload::UploadPipeline;
use orchestrator::{
    create_http_router, AppState, ClusterService, DeletePipeline, DownloadPipeline,
};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Response, Status};
use tower::ServiceExt;
use uuid::Uuid;

/// Estado compartido del Mock Worker para pruebas de borrado y tolerancia a caídas.
#[derive(Clone, Default)]
struct MockWorkerState {
    chunks: Arc<Mutex<HashMap<(String, u32, u32), Vec<u8>>>>,
    deleted_calls: Arc<Mutex<Vec<(String, u32, u32)>>>,
    fail_delete: Arc<Mutex<bool>>,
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
        _request: tonic::Request<tonic::Streaming<StoreChunkRequest>>,
    ) -> Result<Response<StoreChunkResponse>, Status> {
        Err(Status::unimplemented("Not needed for delete tests"))
    }

    type RetrieveChunkStream = ReceiverStream<Result<RetrieveChunkResponse, Status>>;

    async fn retrieve_chunk(
        &self,
        request: tonic::Request<RetrieveChunkRequest>,
    ) -> Result<Response<Self::RetrieveChunkStream>, Status> {
        let req = request.into_inner();
        let data = {
            let guard = self.state.chunks.lock().await;
            guard
                .get(&(req.file_id.clone(), req.version, req.chunk_index))
                .cloned()
                .ok_or_else(|| Status::not_found(format!("Chunk {} not found", req.chunk_index)))?
        };

        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            let meta = ChunkMetadata {
                file_id: req.file_id,
                version: req.version,
                chunk_index: req.chunk_index,
                total_chunk_size: data.len() as u64,
                sha256_checksum: String::new(),
            };

            if tx
                .send(Ok(RetrieveChunkResponse {
                    payload: Some(retrieve_chunk_response::Payload::Metadata(meta)),
                }))
                .await
                .is_err()
            {
                return;
            }

            for piece in data.chunks(64 * 1024) {
                let resp = RetrieveChunkResponse {
                    payload: Some(retrieve_chunk_response::Payload::Data(piece.to_vec())),
                };
                if tx.send(Ok(resp)).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn delete_chunk(
        &self,
        request: tonic::Request<DeleteChunkRequest>,
    ) -> Result<Response<DeleteChunkResponse>, Status> {
        if *self.state.fail_delete.lock().await {
            return Err(Status::unavailable("Simulated unreachable worker during delete"));
        }

        let req = request.into_inner();
        self.state
            .deleted_calls
            .lock()
            .await
            .push((req.file_id.clone(), req.version, req.chunk_index));

        self.state
            .chunks
            .lock()
            .await
            .remove(&(req.file_id, req.version, req.chunk_index));

        Ok(Response::new(DeleteChunkResponse {
            success: true,
            chunks_deleted: 1,
            message: "Deleted successfully".into(),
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

    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(WorkerServiceServer::new(MockWorkerService { state }))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    addr
}

#[tokio::test]
async fn test_happy_path_specific_version_deletion() {
    let pool = init_db_pool(Some("sqlite::memory:")).await.unwrap();
    let repo = Arc::new(NodeRepository::new(pool.clone()));

    // 1. Levantar 2 Mock Workers
    let state1 = MockWorkerState::default();
    let state2 = MockWorkerState::default();
    let addr1 = spawn_mock_worker(state1.clone()).await;
    let addr2 = spawn_mock_worker(state2.clone()).await;

    repo.upsert_node_heartbeat(
        "worker-1",
        "host-1",
        &addr1.to_string(),
        100_000_000,
        80_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    repo.upsert_node_heartbeat(
        "worker-2",
        "host-2",
        &addr2.to_string(),
        100_000_000,
        70_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    let file_id = Uuid::new_v4().to_string();
    let virtual_path = "/docs/spec.pdf";

    let v1_data = b"Specification Draft v1".to_vec();
    let v1_sha256 = hex::encode(Sha256::digest(&v1_data));

    let v2_data = b"Specification Final Release v2".to_vec();
    let v2_sha256 = hex::encode(Sha256::digest(&v2_data));

    // Sembrar ambas versiones en ambos workers
    for state in &[&state1, &state2] {
        state
            .chunks
            .lock()
            .await
            .insert((file_id.clone(), 1, 0), v1_data.clone());
        state
            .chunks
            .lock()
            .await
            .insert((file_id.clone(), 2, 0), v2_data.clone());
    }

    // Registrar archivo con current_version = 2
    sqlx::query("INSERT INTO files (file_id, virtual_path, current_version) VALUES (?1, ?2, 2);")
        .bind(&file_id)
        .bind(virtual_path)
        .execute(&pool)
        .await
        .unwrap();

    // Versión 1 en base de datos
    sqlx::query(
        "INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest) VALUES (?1, 1, ?2, ?3);",
    )
    .bind(&file_id)
    .bind(v1_data.len() as i64)
    .bind(&v1_sha256)
    .execute(&pool)
    .await
    .unwrap();

    // Versión 2 en base de datos
    sqlx::query(
        "INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest) VALUES (?1, 2, ?2, ?3);",
    )
    .bind(&file_id)
    .bind(v2_data.len() as i64)
    .bind(&v2_sha256)
    .execute(&pool)
    .await
    .unwrap();

    // Réplicas de versión 1 y versión 2
    for node_id in &["worker-1", "worker-2"] {
        sqlx::query(
            "INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status) VALUES (?1, 1, 0, ?2, ?3, 'COMMITTED');",
        )
        .bind(&file_id)
        .bind(node_id)
        .bind(&v1_sha256)
        .execute(&pool)
        .await
        .unwrap();

        sqlx::query(
            "INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status) VALUES (?1, 2, 0, ?2, ?3, 'COMMITTED');",
        )
        .bind(&file_id)
        .bind(node_id)
        .bind(&v2_sha256)
        .execute(&pool)
        .await
        .unwrap();
    }

    let placement = Arc::new(PlacementEngine::new(repo.clone()).with_options(10, false, 0.05));
    let upload_pipe = Arc::new(UploadPipeline::new(pool.clone(), placement));
    let download_pipe = Arc::new(DownloadPipeline::new(pool.clone()));
    let delete_pipe = Arc::new(DeletePipeline::new(pool.clone()));
    let cluster_service = Arc::new(ClusterService::new(pool.clone(), 2, 10));
    let app = create_http_router(AppState::new(
        upload_pipe,
        download_pipe,
        delete_pipe,
        cluster_service,
    ));

    // 2. Ejecutar borrado de la versión 2 mediante DELETE /api/v1/files/:file_id?version=2
    let req_delete = Request::builder()
        .method("DELETE")
        .uri(format!("/api/v1/files/{}?version=2", file_id))
        .body(axum::body::Body::empty())
        .unwrap();

    let resp_delete = app.clone().oneshot(req_delete).await.unwrap();
    assert_eq!(resp_delete.status(), StatusCode::OK);

    let delete_body = axum::body::to_bytes(resp_delete.into_body(), usize::MAX)
        .await
        .unwrap();
    let result: DeleteResult = serde_json::from_slice(&delete_body).unwrap();

    assert_eq!(result.file_id, file_id);
    assert_eq!(result.deleted_version, Some(2));
    assert_eq!(result.remaining_version, Some(1));
    assert!(!result.file_deleted, "El archivo aún posee la versión 1 viva");
    assert_eq!(result.purged_chunks, 2, "2 réplicas físicas purgadas");
    assert_eq!(result.pending_purges, 0);

    // 3. Verificar que los workers hayan recibido DeleteChunk ÚNICAMENTE para version 2
    let del1 = state1.deleted_calls.lock().await;
    let del2 = state2.deleted_calls.lock().await;
    assert_eq!(del1.len(), 1);
    assert_eq!(del1[0], (file_id.clone(), 2, 0));
    assert_eq!(del2.len(), 1);
    assert_eq!(del2[0], (file_id.clone(), 2, 0));

    // 4. Verificar que files.current_version haya retrocedido deterministamente a 1 en SQLite
    let current_ver: i64 = sqlx::query_scalar("SELECT current_version FROM files WHERE file_id = ?1;")
        .bind(&file_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(current_ver, 1, "La versión activa debe retroceder a la versión superviviente");

    // 5. Verificar que la versión 2 ya no exista en file_versions
    let v2_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM file_versions WHERE file_id = ?1 AND version_number = 2;",
    )
    .bind(&file_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(v2_count, 0);

    // 6. Verificar que la descarga de la versión 1 siga funcionando con 200 OK
    let req_download_v1 = Request::builder()
        .method("GET")
        .uri(format!("/api/v1/files/{}/download", file_id))
        .body(axum::body::Body::empty())
        .unwrap();

    let resp_download_v1 = app.oneshot(req_download_v1).await.unwrap();
    assert_eq!(resp_download_v1.status(), StatusCode::OK);
    assert_eq!(
        resp_download_v1.headers().get("x-dfs-version").unwrap().to_str().unwrap(),
        "1"
    );
    let downloaded_bytes = axum::body::to_bytes(resp_download_v1.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(downloaded_bytes.as_ref(), v1_data.as_slice());
}

#[tokio::test]
async fn test_full_file_cascade_deletion() {
    let pool = init_db_pool(Some("sqlite::memory:")).await.unwrap();
    let repo = Arc::new(NodeRepository::new(pool.clone()));

    let state = MockWorkerState::default();
    let addr = spawn_mock_worker(state.clone()).await;

    repo.upsert_node_heartbeat(
        "worker-solo",
        "host-solo",
        &addr.to_string(),
        100_000_000,
        80_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    let file_id = Uuid::new_v4().to_string();
    let virtual_path = "/var/log/system.log";

    let data1 = b"Log entry 1".to_vec();
    let data2 = b"Log entry 2".to_vec();

    state.chunks.lock().await.insert((file_id.clone(), 1, 0), data1.clone());
    state.chunks.lock().await.insert((file_id.clone(), 2, 0), data2.clone());

    sqlx::query("INSERT INTO files (file_id, virtual_path, current_version) VALUES (?1, ?2, 2);")
        .bind(&file_id)
        .bind(virtual_path)
        .execute(&pool)
        .await
        .unwrap();

    sqlx::query("INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest) VALUES (?1, 1, 11, 'hash1'), (?1, 2, 11, 'hash2');")
        .bind(&file_id)
        .execute(&pool)
        .await
        .unwrap();

    sqlx::query("INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status) VALUES (?1, 1, 0, 'worker-solo', 'hash1', 'COMMITTED'), (?1, 2, 0, 'worker-solo', 'hash2', 'COMMITTED');")
        .bind(&file_id)
        .execute(&pool)
        .await
        .unwrap();

    let placement = Arc::new(PlacementEngine::new(repo.clone()).with_options(10, false, 0.05));
    let upload_pipe = Arc::new(UploadPipeline::new(pool.clone(), placement));
    let download_pipe = Arc::new(DownloadPipeline::new(pool.clone()));
    let delete_pipe = Arc::new(DeletePipeline::new(pool.clone()));
    let cluster_service = Arc::new(ClusterService::new(pool.clone(), 2, 10));
    let app = create_http_router(AppState::new(
        upload_pipe,
        download_pipe,
        delete_pipe,
        cluster_service,
    ));

    // Ejecutar borrado completo por QUERY PARAM: DELETE /api/v1/files?path=/var/log/system.log
    let req_delete = Request::builder()
        .method("DELETE")
        .uri("/api/v1/files?path=/var/log/system.log")
        .body(axum::body::Body::empty())
        .unwrap();

    let resp_delete = app.clone().oneshot(req_delete).await.unwrap();
    assert_eq!(resp_delete.status(), StatusCode::OK);

    let delete_body = axum::body::to_bytes(resp_delete.into_body(), usize::MAX)
        .await
        .unwrap();
    let result: DeleteResult = serde_json::from_slice(&delete_body).unwrap();

    assert_eq!(result.file_id, file_id);
    assert_eq!(result.deleted_version, None);
    assert_eq!(result.remaining_version, None);
    assert!(result.file_deleted, "El archivo fue eliminado por completo");
    assert_eq!(result.purged_chunks, 2);

    // Verificar que todas las réplicas fueron borradas del mock worker
    let deleted_calls = state.deleted_calls.lock().await;
    assert_eq!(deleted_calls.len(), 2);

    // Verificar cascada completa en SQLite: cero filas en files, file_versions y chunk_replicas
    let files_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM files WHERE file_id = ?1;")
        .bind(&file_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(files_count, 0);

    let versions_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM file_versions WHERE file_id = ?1;")
        .bind(&file_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(versions_count, 0);

    let replicas_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM chunk_replicas WHERE file_id = ?1;")
        .bind(&file_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(replicas_count, 0);

    // Intentar descargar el archivo borrado debe responder 404 Not Found
    let req_download = Request::builder()
        .method("GET")
        .uri("/api/v1/files/download?path=/var/log/system.log")
        .body(axum::body::Body::empty())
        .unwrap();

    let resp_download = app.oneshot(req_download).await.unwrap();
    assert_eq!(resp_download.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_tolerant_deletion_with_unreachable_worker() {
    let pool = init_db_pool(Some("sqlite::memory:")).await.unwrap();
    let repo = Arc::new(NodeRepository::new(pool.clone()));

    // Worker 1 sano
    let state_healthy = MockWorkerState::default();
    let addr_healthy = spawn_mock_worker(state_healthy.clone()).await;

    // Worker 2 caído / falla llamadas de delete
    let state_down = MockWorkerState::default();
    *state_down.fail_delete.lock().await = true;
    let addr_down = spawn_mock_worker(state_down.clone()).await;

    repo.upsert_node_heartbeat(
        "worker-healthy",
        "host-1",
        &addr_healthy.to_string(),
        100_000_000,
        80_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    repo.upsert_node_heartbeat(
        "worker-down",
        "host-2",
        &addr_down.to_string(),
        100_000_000,
        70_000_000,
        "OFFLINE", // Marcado como offline
    )
    .await
    .unwrap();

    let file_id = Uuid::new_v4().to_string();
    let virtual_path = "/archive/backup.tar.gz";

    sqlx::query("INSERT INTO files (file_id, virtual_path, current_version) VALUES (?1, ?2, 1);")
        .bind(&file_id)
        .bind(virtual_path)
        .execute(&pool)
        .await
        .unwrap();

    sqlx::query("INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest) VALUES (?1, 1, 1024, 'sha_backup');")
        .bind(&file_id)
        .execute(&pool)
        .await
        .unwrap();

    // Réplicas asignadas
    sqlx::query("INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status) VALUES (?1, 1, 0, 'worker-healthy', 'sha_backup', 'COMMITTED'), (?1, 1, 0, 'worker-down', 'sha_backup', 'COMMITTED');")
        .bind(&file_id)
        .execute(&pool)
        .await
        .unwrap();

    let placement = Arc::new(PlacementEngine::new(repo.clone()).with_options(10, false, 0.05));
    let upload_pipe = Arc::new(UploadPipeline::new(pool.clone(), placement));
    let download_pipe = Arc::new(DownloadPipeline::new(pool.clone()));
    let delete_pipe = Arc::new(DeletePipeline::new(pool.clone()));
    let cluster_service = Arc::new(ClusterService::new(pool.clone(), 2, 10));
    let app = create_http_router(AppState::new(
        upload_pipe,
        download_pipe,
        delete_pipe,
        cluster_service,
    ));

    // Ejecutar borrado
    let req_delete = Request::builder()
        .method("DELETE")
        .uri(format!("/api/v1/files/{}", file_id))
        .body(axum::body::Body::empty())
        .unwrap();

    let resp_delete = app.oneshot(req_delete).await.unwrap();
    assert_eq!(
        resp_delete.status(),
        StatusCode::OK,
        "El borrado debe retornar 200 OK aún si un worker está caído"
    );

    let delete_body = axum::body::to_bytes(resp_delete.into_body(), usize::MAX)
        .await
        .unwrap();
    let result: DeleteResult = serde_json::from_slice(&delete_body).unwrap();

    assert_eq!(result.file_id, file_id);
    assert!(result.file_deleted);
    assert_eq!(result.purged_chunks, 1, "El worker sano purgó su bloque");
    assert_eq!(result.pending_purges, 1, "La réplica del worker caído fue encolada");

    // Verificar que el worker sano recibió DeleteChunk
    let healthy_calls = state_healthy.deleted_calls.lock().await;
    assert_eq!(healthy_calls.len(), 1);

    // Verificar que la tabla pending_purges contenga el registro para el worker caído
    let pending_rows: Vec<(String, String, i64, i64)> = sqlx::query_as(
        "SELECT node_id, file_id, version, chunk_index FROM pending_purges WHERE file_id = ?1;",
    )
    .bind(&file_id)
    .fetch_all(&pool)
    .await
    .unwrap();

    assert_eq!(pending_rows.len(), 1);
    assert_eq!(pending_rows[0].0, "worker-down");
    assert_eq!(pending_rows[0].1, file_id);
    assert_eq!(pending_rows[0].2, 1);
    assert_eq!(pending_rows[0].3, 0);

    // Verificar que en SQLite el archivo haya sido eliminado de files
    let file_exists: Option<String> = sqlx::query_scalar("SELECT file_id FROM files WHERE file_id = ?1;")
        .bind(&file_id)
        .fetch_optional(&pool)
        .await
        .unwrap();
    assert!(file_exists.is_none());
}
