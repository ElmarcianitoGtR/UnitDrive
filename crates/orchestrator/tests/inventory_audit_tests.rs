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
use orchestrator::grpc::OrchestratorServiceImpl;
use orchestrator::placement::PlacementEngine;
use orchestrator::reconciliation::ReconciliationEngine;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

/// Estado compartido del Mock Worker para simular inventario y auditar llamadas.
#[derive(Clone, Default)]
struct MockWorkerState {
    /// Chunks almacenados: (file_id, version, chunk_index) -> (data, reported_sha256)
    chunks: Arc<Mutex<HashMap<(String, u32, u32), (Vec<u8>, String)>>>,
    /// Registro de llamadas a DeleteChunk recibidas
    deleted_calls: Arc<Mutex<Vec<(String, u32, u32)>>>,
    /// Registro de bloques almacenados vía StoreChunk
    stored_chunks: Arc<Mutex<Vec<(String, u32, u32, Vec<u8>, String)>>>,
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
            (data.clone(), calculated_sha256.clone()),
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
        let (data, sha) = {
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
                sha256_checksum: sha,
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
        for ((fid, ver, idx), (data, sha)) in guard.iter() {
            if req.file_id.is_empty() || req.file_id == *fid {
                chunks.push(StoredChunkInfo {
                    file_id: fid.clone(),
                    version: *ver,
                    chunk_index: *idx,
                    size_bytes: data.len() as u64,
                    sha256_checksum: sha.clone(),
                });
            }
        }

        // Orden determinista
        chunks.sort_by(|a, b| {
            a.file_id
                .cmp(&b.file_id)
                .then(a.version.cmp(&b.version))
                .then(a.chunk_index.cmp(&b.chunk_index))
        });

        Ok(Response::new(ListStoredChunksResponse { chunks }))
    }
}

/// Inicia un Mock Worker gRPC en un puerto efímero.
async fn start_mock_worker() -> (String, MockWorkerState, tokio::sync::oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Error al vincular TcpListener en puerto efímero");
    let addr: SocketAddr = listener.local_addr().expect("Dirección local válida");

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
            .expect("Mock Worker Server falló inesperadamente");
    });

    (format!("http://{}", addr), state, shutdown_tx)
}

#[tokio::test]
async fn test_orphan_chunk_purged_by_inventory_audit() {
    let pool = init_db_pool(Some("sqlite://:memory:"))
        .await
        .expect("Inicialización de SQLite en memoria");

    let (worker1_addr, worker1_state, _shutdown1) = start_mock_worker().await;
    let node1_id = format!("worker-{}", Uuid::new_v4());

    // 1. Registrar Worker 1 como HEALTHY en SQLite
    sqlx::query(
        r#"
        INSERT INTO nodes (node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at)
        VALUES (?1, 'host-1', ?2, 1000000000, 800000000, 'HEALTHY', CURRENT_TIMESTAMP);
        "#,
    )
    .bind(&node1_id)
    .bind(&worker1_addr)
    .execute(&pool)
    .await
    .unwrap();

    let node_repo = Arc::new(NodeRepository::new(pool.clone()));
    let node1 = node_repo.get_node(&node1_id).await.unwrap().expect("Nodo registrado");

    // 2. Colocar un bloque huérfano en Worker 1 (NO existe en SQLite)
    let orphan_data = b"Este bloque es huerfano y debe ser purgado";
    let orphan_sha = hex::encode(Sha256::digest(orphan_data));
    worker1_state.chunks.lock().await.insert(
        ("orphan-file-99".to_string(), 1, 0),
        (orphan_data.to_vec(), orphan_sha),
    );

    let placement = Arc::new(PlacementEngine::new(node_repo.clone()).with_options(10, false, 0.05));
    let reconciliation = ReconciliationEngine::new(pool.clone(), placement, 2);

    // 3. Ejecutar auditoría sobre Worker 1
    let report = reconciliation
        .audit_worker_inventory(&node1)
        .await
        .expect("Auditoría de inventario exitosa");

    // 4. Verificaciones
    assert_eq!(report.node_id, node1_id);
    assert_eq!(report.total_reported_chunks, 1);
    assert_eq!(report.orphan_chunks_purged, 1, "Debe purgar el bloque huérfano");
    assert_eq!(report.missing_replicas_removed, 0);
    assert_eq!(report.corrupted_replicas_removed, 0);

    // Comprobar que el worker recibió la llamada DeleteChunk
    let deleted = worker1_state.deleted_calls.lock().await;
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0], ("orphan-file-99".to_string(), 1, 0));

    // Comprobar que el chunk ya no reside en el worker
    let remaining_chunks = worker1_state.chunks.lock().await;
    assert!(!remaining_chunks.contains_key(&("orphan-file-99".to_string(), 1, 0)));
}

#[tokio::test]
async fn test_corrupted_chunk_detection_and_self_healing_re_replication() {
    let pool = init_db_pool(Some("sqlite://:memory:"))
        .await
        .expect("Inicialización de SQLite en memoria");

    // Spawneamos 3 workers:
    // Worker 1: donante sano con bloque íntegro
    // Worker 2: worker que alberga el bloque corrupto
    // Worker 3: worker sano receptor para auto-recuperación (Self-Healing)
    let (worker1_addr, worker1_state, _shutdown1) = start_mock_worker().await;
    let (worker2_addr, worker2_state, _shutdown2) = start_mock_worker().await;
    let (worker3_addr, worker3_state, _shutdown3) = start_mock_worker().await;

    let node1_id = format!("worker-1-{}", Uuid::new_v4());
    let node2_id = format!("worker-2-{}", Uuid::new_v4());
    let node3_id = format!("worker-3-{}", Uuid::new_v4());

    for (nid, host, addr, avail) in [
        (&node1_id, "host-1", &worker1_addr, 800000000),
        (&node2_id, "host-2", &worker2_addr, 700000000),
        (&node3_id, "host-3", &worker3_addr, 900000000),
    ] {
        sqlx::query(
            r#"
            INSERT INTO nodes (node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at)
            VALUES (?1, ?2, ?3, 1000000000, ?4, 'HEALTHY', CURRENT_TIMESTAMP);
            "#,
        )
        .bind(nid)
        .bind(host)
        .bind(addr)
        .bind(avail)
        .execute(&pool)
        .await
        .unwrap();
    }

    let node_repo = Arc::new(NodeRepository::new(pool.clone()));
    let node2 = node_repo.get_node(&node2_id).await.unwrap().expect("Nodo 2 registrado");

    let file_id = "file-integrity-audit-test";
    let file_data = b"Contenido autentico y legitimo del bloque";
    let authentic_sha256 = hex::encode(Sha256::digest(file_data));
    let corrupted_sha256 = "deadbeef00000000000000000000000000000000000000000000000000000000".to_string();

    // En Worker 1: bloque auténtico
    worker1_state.chunks.lock().await.insert(
        (file_id.to_string(), 1, 0),
        (file_data.to_vec(), authentic_sha256.clone()),
    );

    // En Worker 2: bloque corrupto reportando hash adulterado
    worker2_state.chunks.lock().await.insert(
        (file_id.to_string(), 1, 0),
        (b"Contenido corrupto".to_vec(), corrupted_sha256),
    );

    // En base de datos: el archivo tiene 2 réplicas registradas (Worker 1 y Worker 2)
    sqlx::query(
        r#"
        INSERT INTO files (file_id, virtual_path, current_version)
        VALUES (?1, '/docs/test.txt', 1);
        "#,
    )
    .bind(file_id)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        r#"
        INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest)
        VALUES (?1, 1, ?2, ?3);
        "#,
    )
    .bind(file_id)
    .bind(file_data.len() as i64)
    .bind(&authentic_sha256)
    .execute(&pool)
    .await
    .unwrap();

    // Ambas réplicas registradas como COMMITTED con el checksum esperado
    for nid in [&node1_id, &node2_id] {
        sqlx::query(
            r#"
            INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status)
            VALUES (?1, 1, 0, ?2, ?3, 'COMMITTED');
            "#,
        )
        .bind(file_id)
        .bind(nid)
        .bind(&authentic_sha256)
        .execute(&pool)
        .await
        .unwrap();
    }

    let placement = Arc::new(PlacementEngine::new(node_repo.clone()).with_options(10, true, 0.05));
    let reconciliation = ReconciliationEngine::new(pool.clone(), placement, 2);

    // 1. Ejecutar auditoría sobre Worker 2
    let audit_rep = reconciliation
        .audit_worker_inventory(&node2)
        .await
        .expect("Auditoría de inventario sobre worker 2");

    assert_eq!(audit_rep.corrupted_replicas_removed, 1, "Debe detectar la réplica corrupta");
    assert_eq!(audit_rep.orphan_chunks_purged, 0);

    // Comprobar que a Worker 2 se le ordenó DeleteChunk para purgar el bloque dañado
    let deleted2 = worker2_state.deleted_calls.lock().await;
    assert_eq!(deleted2.len(), 1);
    assert_eq!(deleted2[0], (file_id.to_string(), 1, 0));

    // Comprobar que en SQLite se eliminó la réplica de Worker 2
    let replicas_after_audit: Vec<(String, String)> = sqlx::query_as(
        r#"
        SELECT node_id, status FROM chunk_replicas WHERE file_id = ?1 AND version_number = 1;
        "#,
    )
    .bind(file_id)
    .fetch_all(&pool)
    .await
    .unwrap();

    assert_eq!(replicas_after_audit.len(), 1, "Solo debe quedar la réplica sana de Worker 1");
    assert_eq!(replicas_after_audit[0].0, node1_id);

    // 2. Ejecutar tick del Reconciliador: debe detectar sub-replicación (1 réplica sana < 2)
    // y restaurar automáticamente la réplica en Worker 3 desde Worker 1
    let summary = reconciliation.tick().await.expect("Tick de reconciliación");

    assert_eq!(summary.sub_replicated_chunks_detected, 1);
    assert_eq!(summary.replicated_chunks, 1, "Debe re-replicar hacia Worker 3");

    // Comprobar que Worker 3 recibió el bloque íntegro
    let w3_stored = worker3_state.stored_chunks.lock().await;
    assert_eq!(w3_stored.len(), 1);
    assert_eq!(w3_stored[0].0, file_id);
    assert_eq!(w3_stored[0].3, file_data);

    // Comprobar que SQLite ahora tiene 2 réplicas sanas (Worker 1 y Worker 3)
    let final_replicas: Vec<String> = sqlx::query_as::<_, (String,)>(
        r#"
        SELECT node_id FROM chunk_replicas 
        WHERE file_id = ?1 AND version_number = 1 AND status = 'COMMITTED'
        ORDER BY node_id ASC;
        "#,
    )
    .bind(file_id)
    .fetch_all(&pool)
    .await
    .unwrap()
    .into_iter()
    .map(|r| r.0)
    .collect();

    assert_eq!(final_replicas.len(), 2);
    assert!(final_replicas.contains(&node1_id));
    assert!(final_replicas.contains(&node3_id));

    // 3. Comprobar idempotencia en ciclos subsiguientes
    let next_summary = reconciliation.tick().await.expect("Siguiente tick");
    assert_eq!(next_summary.sub_replicated_chunks_detected, 0);
    assert_eq!(next_summary.replicated_chunks, 0);
}

#[tokio::test]
async fn test_hybrid_reconnection_triggers_full_sync_and_missing_chunk_remedy() {
    let pool = init_db_pool(Some("sqlite://:memory:"))
        .await
        .expect("Inicialización de SQLite en memoria");

    let (worker1_addr, worker1_state, _shutdown1) = start_mock_worker().await;
    let (worker2_addr, worker2_state, _shutdown2) = start_mock_worker().await;

    let node1_id = format!("worker-1-{}", Uuid::new_v4());
    let node2_id = format!("worker-2-{}", Uuid::new_v4());

    // Worker 1 está OFFLINE inicialmente
    sqlx::query(
        r#"
        INSERT INTO nodes (node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at)
        VALUES (?1, 'host-1', ?2, 1000000000, 800000000, 'OFFLINE', datetime('now', '-30 seconds'));
        "#,
    )
    .bind(&node1_id)
    .bind(&worker1_addr)
    .execute(&pool)
    .await
    .unwrap();

    // Worker 2 está HEALTHY
    sqlx::query(
        r#"
        INSERT INTO nodes (node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at)
        VALUES (?1, 'host-2', ?2, 1000000000, 800000000, 'HEALTHY', CURRENT_TIMESTAMP);
        "#,
    )
    .bind(&node2_id)
    .bind(&worker2_addr)
    .execute(&pool)
    .await
    .unwrap();

    let file_id = "missing-chunk-file";
    let file_data = b"Datos que worker 1 perdio mientras estaba caido";
    let authentic_sha256 = hex::encode(Sha256::digest(file_data));

    // Worker 2 tiene la copia íntegra
    worker2_state.chunks.lock().await.insert(
        (file_id.to_string(), 1, 0),
        (file_data.to_vec(), authentic_sha256.clone()),
    );
    // Worker 1 NO tiene el bloque (vacío)

    // En BD, ambos figuran con réplica
    sqlx::query(
        r#"
        INSERT INTO files (file_id, virtual_path, current_version)
        VALUES (?1, '/docs/missing.txt', 1);
        "#,
    )
    .bind(file_id)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        r#"
        INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest)
        VALUES (?1, 1, ?2, ?3);
        "#,
    )
    .bind(file_id)
    .bind(file_data.len() as i64)
    .bind(&authentic_sha256)
    .execute(&pool)
    .await
    .unwrap();

    for nid in [&node1_id, &node2_id] {
        sqlx::query(
            r#"
            INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status)
            VALUES (?1, 1, 0, ?2, ?3, 'COMMITTED');
            "#,
        )
        .bind(file_id)
        .bind(nid)
        .bind(&authentic_sha256)
        .execute(&pool)
        .await
        .unwrap();
    }

    let node_repo = Arc::new(NodeRepository::new(pool.clone()));
    let placement = Arc::new(PlacementEngine::new(node_repo.clone()).with_options(10, false, 0.05));
    let reconciliation = Arc::new(ReconciliationEngine::new(pool.clone(), placement, 2));

    let grpc_service = OrchestratorServiceImpl::new(node_repo)
        .with_reconciliation_engine(reconciliation.clone());

    use common::orchestrator_service_server::OrchestratorService;

    // Worker 1 envía Heartbeat para reincorporarse (transición OFFLINE -> HEALTHY)
    let hb_req = Request::new(HeartbeatRequest {
        node_id: node1_id.clone(),
        status: common::NodeStatus::Healthy as i32,
        total_disk_bytes: 1000000000,
        available_disk_bytes: 800000000,
        stored_chunks_count: 0,
        cpu_usage_pct: 5.0,
        timestamp_epoch_ms: 123456,
        advertised_address: worker1_addr.clone(),
    });

    let hb_resp = grpc_service.send_heartbeat(hb_req).await.unwrap().into_inner();

    // Comprobar que trigger_full_sync fue activado ante la reconexión
    assert!(hb_resp.trigger_full_sync, "Debe solicitar sincronización completa tras reconexión");

    // Dar una pequeña ventana para que la tarea asíncrona de auditoría complete
    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

    // Comprobar que en BD la réplica faltante de Worker 1 fue descartada
    let node1_replicas: Vec<(String,)> = sqlx::query_as(
        r#"
        SELECT node_id FROM chunk_replicas WHERE node_id = ?1;
        "#,
    )
    .bind(&node1_id)
    .fetch_all(&pool)
    .await
    .unwrap();

    assert_eq!(node1_replicas.len(), 0, "La réplica faltante debió ser descartada del catálogo");

    // Ejecutar tick de reconciliación: Worker 1 (ahora sano) debe recibir la copia desde Worker 2
    let summary = reconciliation.tick().await.expect("Tick de reconciliación");
    assert_eq!(summary.sub_replicated_chunks_detected, 1);
    assert_eq!(summary.replicated_chunks, 1);

    // Comprobar que Worker 1 ahora tiene el chunk restaurado
    let w1_chunks = worker1_state.stored_chunks.lock().await;
    assert_eq!(w1_chunks.len(), 1);
    assert_eq!(w1_chunks[0].0, file_id);
}
