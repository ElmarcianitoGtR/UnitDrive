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

/// Estado compartido del Mock Worker para pruebas de descarga y failover dinámico.
#[derive(Clone, Default)]
struct MockWorkerState {
    chunks: Arc<Mutex<HashMap<(String, u32, u32), Vec<u8>>>>,
    fail_retrieve_rpc: Arc<Mutex<bool>>,
    cut_stream_after_first_fragment: Arc<Mutex<bool>>,
    return_corrupt_data: Arc<Mutex<bool>>,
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
        Err(Status::unimplemented("Not needed for download tests"))
    }

    type RetrieveChunkStream = ReceiverStream<Result<RetrieveChunkResponse, Status>>;

    async fn retrieve_chunk(
        &self,
        request: tonic::Request<RetrieveChunkRequest>,
    ) -> Result<Response<Self::RetrieveChunkStream>, Status> {
        if *self.state.fail_retrieve_rpc.lock().await {
            return Err(Status::unavailable("Simulated Worker unavailable / RPC failure"));
        }

        let req = request.into_inner();
        let data = {
            let guard = self.state.chunks.lock().await;
            guard
                .get(&(req.file_id.clone(), req.version, req.chunk_index))
                .cloned()
                .ok_or_else(|| Status::not_found(format!("Chunk {} not found", req.chunk_index)))?
        };

        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let cut_stream = *self.state.cut_stream_after_first_fragment.lock().await;
        let corrupt = *self.state.return_corrupt_data.lock().await;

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

            let mut data_to_send = data;
            if corrupt && !data_to_send.is_empty() {
                data_to_send[0] ^= 0xFF; // Corromper un byte intencionalmente
            }

            for (i, piece) in data_to_send.chunks(64 * 1024).enumerate() {
                let resp = RetrieveChunkResponse {
                    payload: Some(retrieve_chunk_response::Payload::Data(piece.to_vec())),
                };

                if tx.send(Ok(resp)).await.is_err() {
                    break;
                }

                if cut_stream && i == 0 {
                    // Simular corte abrupto del stream tras el primer fragmento
                    let _ = tx
                        .send(Err(Status::aborted("Simulated abrupt socket disconnect")))
                        .await;
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn delete_chunk(
        &self,
        _request: tonic::Request<DeleteChunkRequest>,
    ) -> Result<Response<DeleteChunkResponse>, Status> {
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
async fn test_happy_path_download() {
    let pool = init_db_pool(Some("sqlite::memory:")).await.unwrap();
    let repo = Arc::new(NodeRepository::new(pool.clone()));

    // 1. Levantar 2 Mock Workers
    let state1 = MockWorkerState::default();
    let state2 = MockWorkerState::default();
    let addr1 = spawn_mock_worker(state1.clone()).await;
    let addr2 = spawn_mock_worker(state2.clone()).await;

    // Registrar nodos en el catálogo SQLite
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

    // 2. Generar datos del archivo (1.5 MB con bytes variados)
    let payload_size = 1536 * 1024; // 1.5 MB
    let sample_data: Vec<u8> = (0..payload_size).map(|i| (i % 241) as u8).collect();
    let file_sha256 = hex::encode(Sha256::digest(&sample_data));
    let file_id = Uuid::new_v4().to_string();
    let virtual_path = "/docs/manual.pdf";

    // Sembrar bloques en ambos workers
    state1
        .chunks
        .lock()
        .await
        .insert((file_id.clone(), 1, 0), sample_data.clone());
    state2
        .chunks
        .lock()
        .await
        .insert((file_id.clone(), 1, 0), sample_data.clone());

    // 3. Registrar archivo y réplicas en SQLite
    sqlx::query("INSERT INTO files (file_id, virtual_path, current_version) VALUES (?1, ?2, 1);")
        .bind(&file_id)
        .bind(virtual_path)
        .execute(&pool)
        .await
        .unwrap();

    sqlx::query(
        "INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest) VALUES (?1, 1, ?2, ?3);",
    )
    .bind(&file_id)
    .bind(payload_size as i64)
    .bind(&file_sha256)
    .execute(&pool)
    .await
    .unwrap();

    // Insertar réplicas en ambos workers
    for node_id in &["worker-1", "worker-2"] {
        sqlx::query(
            "INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status) VALUES (?1, 1, 0, ?2, ?3, 'COMMITTED');",
        )
        .bind(&file_id)
        .bind(node_id)
        .bind(&file_sha256)
        .execute(&pool)
        .await
        .unwrap();
    }

    // Configurar router Axum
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

    // A) Prueba de descarga vía QUERY PARAM: GET /api/v1/files/download?path=/docs/manual.pdf
    let req_by_path = Request::builder()
        .method("GET")
        .uri("/api/v1/files/download?path=/docs/manual.pdf")
        .body(axum::body::Body::empty())
        .unwrap();

    let resp_by_path = app.clone().oneshot(req_by_path).await.unwrap();
    assert_eq!(resp_by_path.status(), StatusCode::OK);

    assert_eq!(
        resp_by_path
            .headers()
            .get("content-disposition")
            .unwrap()
            .to_str()
            .unwrap(),
        "attachment; filename=\"manual.pdf\""
    );
    assert_eq!(
        resp_by_path
            .headers()
            .get("content-length")
            .unwrap()
            .to_str()
            .unwrap(),
        payload_size.to_string()
    );
    assert_eq!(
        resp_by_path
            .headers()
            .get("x-dfs-checksum-sha256")
            .unwrap()
            .to_str()
            .unwrap(),
        file_sha256
    );
    assert_eq!(
        resp_by_path
            .headers()
            .get("x-dfs-version")
            .unwrap()
            .to_str()
            .unwrap(),
        "1"
    );

    let body_bytes = axum::body::to_bytes(resp_by_path.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body_bytes.len(), payload_size);
    assert_eq!(body_bytes.as_ref(), sample_data.as_slice());

    // B) Prueba de descarga vía PATH PARAM: GET /api/v1/files/{file_id}/download
    let req_by_id = Request::builder()
        .method("GET")
        .uri(format!("/api/v1/files/{}/download", file_id))
        .body(axum::body::Body::empty())
        .unwrap();

    let resp_by_id = app.oneshot(req_by_id).await.unwrap();
    assert_eq!(resp_by_id.status(), StatusCode::OK);

    let body_bytes_id = axum::body::to_bytes(resp_by_id.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body_bytes_id.len(), payload_size);
    assert_eq!(hex::encode(Sha256::digest(&body_bytes_id)), file_sha256);
}

#[tokio::test]
async fn test_dynamic_failover_and_replica_switch() {
    let pool = init_db_pool(Some("sqlite::memory:")).await.unwrap();
    let repo = Arc::new(NodeRepository::new(pool.clone()));

    // 1. Levantar 2 Mock Workers: Worker A (falla a mitad) y Worker B (sano)
    let state_a = MockWorkerState::default();
    let state_b = MockWorkerState::default();

    // Configurar Worker A para cortar el stream abruptamente tras el primer fragmento de 64 KB
    *state_a.cut_stream_after_first_fragment.lock().await = true;

    let addr_a = spawn_mock_worker(state_a.clone()).await;
    let addr_b = spawn_mock_worker(state_b.clone()).await;

    // Worker A tiene mayor espacio libre disponible (90 MB vs 60 MB), por lo que el algoritmo
    // lo priorizará primero
    repo.upsert_node_heartbeat(
        "worker-a",
        "host-a",
        &addr_a.to_string(),
        100_000_000,
        90_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    repo.upsert_node_heartbeat(
        "worker-b",
        "host-b",
        &addr_b.to_string(),
        100_000_000,
        60_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    // 2. Generar datos del archivo (512 KB)
    let payload_size = 512 * 1024;
    let sample_data: Vec<u8> = (0..payload_size).map(|i| (i % 199) as u8).collect();
    let file_sha256 = hex::encode(Sha256::digest(&sample_data));
    let file_id = Uuid::new_v4().to_string();
    let virtual_path = "/data/dataset.bin";

    // Sembrar el archivo en ambos workers
    state_a
        .chunks
        .lock()
        .await
        .insert((file_id.clone(), 1, 0), sample_data.clone());
    state_b
        .chunks
        .lock()
        .await
        .insert((file_id.clone(), 1, 0), sample_data.clone());

    // 3. Registrar en SQLite
    sqlx::query("INSERT INTO files (file_id, virtual_path, current_version) VALUES (?1, ?2, 1);")
        .bind(&file_id)
        .bind(virtual_path)
        .execute(&pool)
        .await
        .unwrap();

    sqlx::query(
        "INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest) VALUES (?1, 1, ?2, ?3);",
    )
    .bind(&file_id)
    .bind(payload_size as i64)
    .bind(&file_sha256)
    .execute(&pool)
    .await
    .unwrap();

    // Registrar réplicas en Worker A y Worker B
    for node_id in &["worker-a", "worker-b"] {
        sqlx::query(
            "INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status) VALUES (?1, 1, 0, ?2, ?3, 'COMMITTED');",
        )
        .bind(&file_id)
        .bind(node_id)
        .bind(&file_sha256)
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

    // 4. Solicitar la descarga: Worker A fallará a mitad del chunk, y el pipeline debe
    // automáticamente realizar failover a Worker B sin interrumpir al cliente
    let request = Request::builder()
        .method("GET")
        .uri(format!("/api/v1/files/{}/download", file_id))
        .body(axum::body::Body::empty())
        .unwrap();

    let response = app.oneshot(request).await.unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "La descarga debe responder 200 OK"
    );

    let downloaded_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();

    assert_eq!(
        downloaded_bytes.len(),
        payload_size,
        "La descarga debe completarse con el tamaño íntegro esperado"
    );
    assert_eq!(
        hex::encode(Sha256::digest(&downloaded_bytes)),
        file_sha256,
        "El hash del archivo descargado debe ser idéntico al original tras el failover"
    );
}

#[tokio::test]
async fn test_version_resolution_download() {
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
    let virtual_path = "/configs/app.json";

    let v1_data = b"{\"app\": \"v1\"}".to_vec();
    let v1_sha256 = hex::encode(Sha256::digest(&v1_data));

    let v2_data = b"{\"app\": \"v2\", \"updated\": true}".to_vec();
    let v2_sha256 = hex::encode(Sha256::digest(&v2_data));

    // Sembrar ambas versiones en el worker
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

    // 1. Registrar archivo con current_version = 2
    sqlx::query("INSERT INTO files (file_id, virtual_path, current_version) VALUES (?1, ?2, 2);")
        .bind(&file_id)
        .bind(virtual_path)
        .execute(&pool)
        .await
        .unwrap();

    // 2. Registrar versión 1
    sqlx::query(
        "INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest) VALUES (?1, 1, ?2, ?3);",
    )
    .bind(&file_id)
    .bind(v1_data.len() as i64)
    .bind(&v1_sha256)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status) VALUES (?1, 1, 0, 'worker-solo', ?2, 'COMMITTED');",
    )
    .bind(&file_id)
    .bind(&v1_sha256)
    .execute(&pool)
    .await
    .unwrap();

    // 3. Registrar versión 2
    sqlx::query(
        "INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest) VALUES (?1, 2, ?2, ?3);",
    )
    .bind(&file_id)
    .bind(v2_data.len() as i64)
    .bind(&v2_sha256)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status) VALUES (?1, 2, 0, 'worker-solo', ?2, 'COMMITTED');",
    )
    .bind(&file_id)
    .bind(&v2_sha256)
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

    // A) Descarga por defecto (sin especificar versión) -> Debe retornar versión 2
    let req_default = Request::builder()
        .method("GET")
        .uri("/api/v1/files/download?path=/configs/app.json")
        .body(axum::body::Body::empty())
        .unwrap();

    let resp_default = app.clone().oneshot(req_default).await.unwrap();
    assert_eq!(resp_default.status(), StatusCode::OK);
    assert_eq!(
        resp_default
            .headers()
            .get("x-dfs-version")
            .unwrap()
            .to_str()
            .unwrap(),
        "2"
    );
    let bytes_default = axum::body::to_bytes(resp_default.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(bytes_default.as_ref(), v2_data.as_slice());

    // B) Descarga solicitando explícitamente versión 1 -> Debe retornar versión 1
    let req_v1 = Request::builder()
        .method("GET")
        .uri("/api/v1/files/download?path=/configs/app.json&version=1")
        .body(axum::body::Body::empty())
        .unwrap();

    let resp_v1 = app.clone().oneshot(req_v1).await.unwrap();
    assert_eq!(resp_v1.status(), StatusCode::OK);
    assert_eq!(
        resp_v1
            .headers()
            .get("x-dfs-version")
            .unwrap()
            .to_str()
            .unwrap(),
        "1"
    );
    let bytes_v1 = axum::body::to_bytes(resp_v1.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(bytes_v1.as_ref(), v1_data.as_slice());

    // C) Descarga solicitando versión inexistente -> Debe retornar 404 Not Found
    let req_v99 = Request::builder()
        .method("GET")
        .uri("/api/v1/files/download?path=/configs/app.json&version=99")
        .body(axum::body::Body::empty())
        .unwrap();

    let resp_v99 = app.oneshot(req_v99).await.unwrap();
    assert_eq!(resp_v99.status(), StatusCode::NOT_FOUND);
}
