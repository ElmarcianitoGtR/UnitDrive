use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use common::{
    retrieve_chunk_response, store_chunk_request,
    worker_service_server::{WorkerService, WorkerServiceServer},
    ChunkMetadata, DeleteChunkRequest, DeleteChunkResponse, HeartbeatRequest,
    HeartbeatResponse, ListStoredChunksRequest, ListStoredChunksResponse,
    RetrieveChunkRequest, RetrieveChunkResponse, StoreChunkRequest, StoreChunkResponse,
    StoredChunkInfo, StorageErrorCode,
};
use orchestrator::db::{init_db_pool, NodeRepository};
use orchestrator::placement::PlacementEngine;
use orchestrator::reconciliation::ReconciliationEngine;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

/// Estado compartido del Mock Worker para registrar operaciones y simular chunks.
#[derive(Clone, Default)]
struct MockWorkerState {
    chunks: Arc<Mutex<HashMap<(String, u32, u32), Vec<u8>>>>,
    stored_chunks: Arc<Mutex<Vec<(String, u32, u32, Vec<u8>, String)>>>,
    deleted_calls: Arc<Mutex<Vec<(String, u32, u32)>>>,
}

struct MockWorkerService {
    state: MockWorkerState,
}

#[tonic::async_trait]
impl WorkerService for MockWorkerService {
    async fn send_heartbeat(
        &self,
        _request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        Ok(Response::new(HeartbeatResponse {
            acknowledged: true,
            server_time_epoch_ms: 1000,
            trigger_full_sync: false,
        }))
    }

    async fn store_chunk(
        &self,
        request: Request<Streaming<StoreChunkRequest>>,
    ) -> Result<Response<StoreChunkResponse>, Status> {
        let mut stream = request.into_inner();
        let first_msg = stream
            .message()
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .expect("Primer mensaje debe contener metadatos");

        let meta = match first_msg.payload {
            Some(store_chunk_request::Payload::Metadata(m)) => m,
            _ => panic!("Se esperaba encabezado Metadata en el primer mensaje"),
        };

        let mut data = Vec::new();
        while let Some(msg) = stream.message().await.map_err(|e| Status::internal(e.to_string()))? {
            if let Some(store_chunk_request::Payload::Data(bytes)) = msg.payload {
                data.extend_from_slice(&bytes);
            }
        }

        let calculated_sha256 = hex::encode(Sha256::digest(&data));
        self.state.stored_chunks.lock().await.push((
            meta.file_id.clone(),
            meta.version,
            meta.chunk_index,
            data.clone(),
            meta.sha256_checksum.clone(),
        ));

        self.state.chunks.lock().await.insert(
            (meta.file_id, meta.version, meta.chunk_index),
            data.clone(),
        );

        Ok(Response::new(StoreChunkResponse {
            success: true,
            error_code: StorageErrorCode::StorageErrorNone as i32,
            message: "Chunk almacenado exitosamente".to_string(),
            verified_sha256: calculated_sha256,
            bytes_written: data.len() as u64,
        }))
    }

    type RetrieveChunkStream = ReceiverStream<Result<RetrieveChunkResponse, Status>>;

    async fn retrieve_chunk(
        &self,
        request: Request<RetrieveChunkRequest>,
    ) -> Result<Response<Self::RetrieveChunkStream>, Status> {
        let req = request.into_inner();
        let data = {
            let guard = self.state.chunks.lock().await;
            guard
                .get(&(req.file_id.clone(), req.version, req.chunk_index))
                .cloned()
                .ok_or_else(|| Status::not_found(format!("Chunk {} no encontrado", req.chunk_index)))?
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
        request: Request<DeleteChunkRequest>,
    ) -> Result<Response<DeleteChunkResponse>, Status> {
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
            message: "Chunk eliminado exitosamente".to_string(),
        }))
    }

    async fn list_stored_chunks(
        &self,
        request: Request<ListStoredChunksRequest>,
    ) -> Result<Response<ListStoredChunksResponse>, Status> {
        let req = request.into_inner();
        let guard = self.state.chunks.lock().await;
        let mut chunks = Vec::new();
        for ((fid, ver, idx), data) in guard.iter() {
            if req.file_id.is_empty() || req.file_id == *fid {
                let sha = hex::encode(Sha256::digest(data));
                chunks.push(StoredChunkInfo {
                    file_id: fid.clone(),
                    version: *ver,
                    chunk_index: *idx,
                    size_bytes: data.len() as u64,
                    sha256_checksum: sha,
                });
            }
        }
        Ok(Response::new(ListStoredChunksResponse { chunks }))
    }
}

/// Inicia un Mock Worker gRPC en un puerto efímero.
async fn start_mock_worker() -> (String, MockWorkerState, tokio::sync::oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Error al vincular TcpListener en puerto efímero");
    let addr: SocketAddr = listener
        .local_addr()
        .expect("Error al obtener dirección local");
    let addr_str = format!("127.0.0.1:{}", addr.port());

    let state = MockWorkerState::default();
    let service = MockWorkerService {
        state: state.clone(),
    };

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(WorkerServiceServer::new(service))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });

    (addr_str, state, shutdown_tx)
}

#[tokio::test]
async fn test_self_healing_sub_replication() {
    let pool = init_db_pool(Some("sqlite::memory:"))
        .await
        .expect("Inicialización de SQLite en memoria fallida");
    let node_repo = Arc::new(NodeRepository::new(pool.clone()));

    // 1. Iniciar mock workers
    let (addr1, state1, _tx1) = start_mock_worker().await;
    let (addr2, _state2, _tx2) = start_mock_worker().await;
    let (addr3, state3, _tx3) = start_mock_worker().await;

    let worker1_id = Uuid::new_v4().to_string();
    let worker2_id = Uuid::new_v4().to_string();
    let worker3_id = Uuid::new_v4().to_string();

    // Registrar Worker 1 y Worker 2 como HEALTHY
    node_repo
        .upsert_node_heartbeat(
            &worker1_id,
            "host-1",
            &addr1,
            1_000_000_000,
            800_000_000,
            "HEALTHY",
        )
        .await
        .expect("Upsert Worker 1");
    node_repo
        .upsert_node_heartbeat(
            &worker2_id,
            "host-2",
            &addr2,
            1_000_000_000,
            800_000_000,
            "HEALTHY",
        )
        .await
        .expect("Upsert Worker 2");

    // 2. Registrar archivo con réplicas en Worker 1 y Worker 2 (DFS_REPLICATION_FACTOR = 2)
    let file_id = "test-healing-file-1";
    let virtual_path = "/data/important-doc.pdf";
    let version_number = 1;
    let chunk_data = b"Contenido critico para validacion del motor de auto-recuperacion Self-Healing DFS";
    let chunk_sha256 = hex::encode(Sha256::digest(chunk_data));

    // Cargar el chunk en el almacenamiento en memoria de Worker 1
    state1.chunks.lock().await.insert(
        (file_id.to_string(), version_number, 0),
        chunk_data.to_vec(),
    );

    // Persistir metadatos en catálogo SQLite
    sqlx::query(
        "INSERT INTO files (file_id, virtual_path, current_version) VALUES (?1, ?2, ?3);",
    )
    .bind(file_id)
    .bind(virtual_path)
    .bind(version_number)
    .execute(&pool)
    .await
    .expect("Insert files");

    sqlx::query(
        "INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest) VALUES (?1, ?2, ?3, ?4);",
    )
    .bind(file_id)
    .bind(version_number)
    .bind(chunk_data.len() as i64)
    .bind(&chunk_sha256)
    .execute(&pool)
    .await
    .expect("Insert file_versions");

    sqlx::query(
        "INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status) VALUES (?1, ?2, ?3, ?4, ?5, 'COMMITTED');",
    )
    .bind(file_id)
    .bind(version_number)
    .bind(0)
    .bind(&worker1_id)
    .bind(&chunk_sha256)
    .execute(&pool)
    .await
    .expect("Insert replica 1");

    sqlx::query(
        "INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status) VALUES (?1, ?2, ?3, ?4, ?5, 'COMMITTED');",
    )
    .bind(file_id)
    .bind(version_number)
    .bind(0)
    .bind(&worker2_id)
    .bind(&chunk_sha256)
    .execute(&pool)
    .await
    .expect("Insert replica 2");

    // 3. Marcar Worker 2 como OFFLINE
    sqlx::query("UPDATE nodes SET status = 'OFFLINE' WHERE node_id = ?1;")
        .bind(&worker2_id)
        .execute(&pool)
        .await
        .expect("Update Worker 2 OFFLINE");

    // 4. Registrar Worker 3 como HEALTHY
    node_repo
        .upsert_node_heartbeat(
            &worker3_id,
            "host-3",
            &addr3,
            1_000_000_000,
            800_000_000,
            "HEALTHY",
        )
        .await
        .expect("Upsert Worker 3");

    // 5. Configurar e instanciar ReconciliationEngine con factor de replicación 2
    let placement = Arc::new(PlacementEngine::new(node_repo.clone()).with_options(10, false, 0.05));
    let engine = ReconciliationEngine::new(pool.clone(), placement, 2);

    // 6. Ejecutar un ciclo del reconciliador
    let summary = engine.tick().await.expect("Error al ejecutar tick del reconciliador");

    // Validar métricas de reconciliación
    assert_eq!(summary.sub_replicated_chunks_detected, 1);
    assert_eq!(summary.replicated_chunks, 1);

    // Validar que Worker 3 haya recibido StoreChunk con los datos intactos
    let stored_in_worker3 = state3.stored_chunks.lock().await;
    assert_eq!(stored_in_worker3.len(), 1, "Worker 3 debe haber recibido exactamente 1 chunk");
    assert_eq!(stored_in_worker3[0].0, file_id);
    assert_eq!(stored_in_worker3[0].1, version_number);
    assert_eq!(stored_in_worker3[0].2, 0);
    assert_eq!(stored_in_worker3[0].3, chunk_data);
    assert_eq!(stored_in_worker3[0].4, chunk_sha256);

    // Validar que chunk_replicas refleje la nueva réplica en Worker 3
    let replicas: Vec<(String, String)> = sqlx::query_as(
        "SELECT node_id, status FROM chunk_replicas WHERE file_id = ?1 AND version_number = ?2 AND chunk_index = 0 ORDER BY node_id ASC;",
    )
    .bind(file_id)
    .bind(version_number)
    .fetch_all(&pool)
    .await
    .expect("Consulta de chunk_replicas");

    let replica_node_ids: Vec<String> = replicas.iter().map(|r| r.0.clone()).collect();
    assert!(replica_node_ids.contains(&worker1_id), "Worker 1 debe seguir registrado");
    assert!(replica_node_ids.contains(&worker2_id), "Worker 2 debe seguir registrado (offline)");
    assert!(replica_node_ids.contains(&worker3_id), "Worker 3 debe estar registrado como nueva réplica");

    let worker3_replica = replicas.iter().find(|r| r.0 == worker3_id).unwrap();
    assert_eq!(worker3_replica.1, "COMMITTED", "Estado de la réplica en Worker 3 debe ser COMMITTED");

    // 7. Ejecutar un segundo tick para verificar idempotencia (el chunk ya tiene 2 réplicas sanas: Worker 1 y Worker 3)
    let second_summary = engine.tick().await.expect("Segundo tick");
    assert_eq!(second_summary.sub_replicated_chunks_detected, 0, "No debe haber chunks sub-replicados");
    assert_eq!(second_summary.replicated_chunks, 0, "No se deben crear réplicas adicionales");
}

#[tokio::test]
async fn test_pending_purges_flush() {
    let pool = init_db_pool(Some("sqlite::memory:"))
        .await
        .expect("Inicialización de SQLite en memoria fallida");
    let node_repo = Arc::new(NodeRepository::new(pool.clone()));

    // 1. Iniciar mock worker
    let (addr1, state1, _tx1) = start_mock_worker().await;
    let worker1_id = Uuid::new_v4().to_string();

    // 2. Registrar Worker 1 como OFFLINE en nodes
    node_repo
        .upsert_node_heartbeat(
            &worker1_id,
            "host-purge-1",
            &addr1,
            1_000_000_000,
            800_000_000,
            "OFFLINE",
        )
        .await
        .expect("Upsert Worker 1");

    sqlx::query("UPDATE nodes SET status = 'OFFLINE' WHERE node_id = ?1;")
        .bind(&worker1_id)
        .execute(&pool)
        .await
        .expect("Set OFFLINE");

    // 3. Registrar orden en pending_purges para el worker caído
    let file_id = "purge-target-file-uuid";
    let version = 2;
    let chunk_index = 0;

    sqlx::query(
        "INSERT INTO pending_purges (node_id, file_id, version, chunk_index) VALUES (?1, ?2, ?3, ?4);",
    )
    .bind(&worker1_id)
    .bind(file_id)
    .bind(version as i64)
    .bind(chunk_index as i64)
    .execute(&pool)
    .await
    .expect("Insert pending_purges");

    let placement = Arc::new(PlacementEngine::new(node_repo.clone()).with_options(10, false, 0.05));
    let engine = ReconciliationEngine::new(pool.clone(), placement, 2);

    // 4. Ejecutar tick con worker aún OFFLINE: no debe drenar
    let summary1 = engine.tick().await.expect("Primer tick");
    assert_eq!(summary1.drained_purges, 0, "No debe purgar en worker OFFLINE");

    let pending_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pending_purges;")
        .fetch_one(&pool)
        .await
        .expect("Count pending_purges");
    assert_eq!(pending_count, 1, "La orden debe permanecer en pending_purges");

    let deleted_calls_len = state1.deleted_calls.lock().await.len();
    assert_eq!(deleted_calls_len, 0, "No debe haber llamadas a delete_chunk");

    // 5. Reactivar el worker a estado HEALTHY
    sqlx::query("UPDATE nodes SET status = 'HEALTHY' WHERE node_id = ?1;")
        .bind(&worker1_id)
        .execute(&pool)
        .await
        .expect("Set HEALTHY");

    // 6. Ejecutar tick del reconciliador
    let summary2 = engine.tick().await.expect("Segundo tick con worker HEALTHY");
    assert_eq!(summary2.drained_purges, 1, "Debe haber drenado 1 purga");

    // 7. Comprobar que el worker recibió DeleteChunk
    let deleted_calls = state1.deleted_calls.lock().await;
    assert_eq!(deleted_calls.len(), 1, "Worker 1 debe haber recibido DeleteChunk");
    assert_eq!(deleted_calls[0].0, file_id);
    assert_eq!(deleted_calls[0].1, version);
    assert_eq!(deleted_calls[0].2, chunk_index);

    // 8. Comprobar que la fila de pending_purges fue eliminada
    let final_pending_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pending_purges;")
        .fetch_one(&pool)
        .await
        .expect("Final count pending_purges");
    assert_eq!(final_pending_count, 0, "La fila en pending_purges debe haber sido eliminada");
}
