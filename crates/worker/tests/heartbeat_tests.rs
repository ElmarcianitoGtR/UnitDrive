use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use common::{
    orchestrator_service_server::{OrchestratorService, OrchestratorServiceServer},
    HeartbeatRequest, HeartbeatResponse, NodeStatus,
};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};
use worker::{HeartbeatService, StorageEngine, WorkerConfig};

/// Mock del servicio OrchestratorService para pruebas de integración.
#[derive(Clone, Default)]
struct MockOrchestrator {
    received_heartbeats: Arc<Mutex<Vec<HeartbeatRequest>>>,
}

#[tonic::async_trait]
impl OrchestratorService for MockOrchestrator {
    async fn send_heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let req = request.into_inner();
        self.received_heartbeats.lock().await.push(req);
        Ok(Response::new(HeartbeatResponse {
            acknowledged: true,
            server_time_epoch_ms: 1700000000000,
            trigger_full_sync: false,
        }))
    }
}

/// Helper para levantar el mock del orquestador en un puerto efímero.
async fn spawn_mock_orchestrator(
    listener: TcpListener,
    mock: MockOrchestrator,
) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
    let addr = listener.local_addr().expect("Dirección local del listener");
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(OrchestratorServiceServer::new(mock))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("Mock orchestrator server");
    });

    (addr, shutdown_tx)
}

#[tokio::test]
async fn test_heartbeat_sends_telemetry_and_persisted_identity() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock = MockOrchestrator::default();
    let heartbeats_log = mock.received_heartbeats.clone();
    let (mock_addr, _shutdown_mock) = spawn_mock_orchestrator(listener, mock).await;

    let temp_dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(StorageEngine::new(temp_dir.path()));

    let worker_node_id = "worker-uuid-test-1234".to_string();
    let advertised_addr = "192.168.1.150:50051".to_string();

    let config = WorkerConfig {
        storage_dir: temp_dir.path().to_path_buf(),
        bind_addr: "127.0.0.1:50051".parse().unwrap(),
        advertised_address: advertised_addr.clone(),
        orchestrator_url: format!("http://{}", mock_addr),
        node_id: worker_node_id.clone(),
    };

    // Usar intervalos cortos para la prueba
    let heartbeat = HeartbeatService::new(config, storage).with_intervals(
        Duration::from_millis(50),
        Duration::from_millis(50),
        Duration::from_millis(200),
    );

    let shutdown_hb = heartbeat.spawn();

    // Esperar a recibir al menos 1 heartbeat
    let timeout = Duration::from_secs(3);
    let start = std::time::Instant::now();
    loop {
        if heartbeats_log.lock().await.len() >= 1 {
            break;
        }
        if start.elapsed() > timeout {
            panic!("Timeout esperando recepción de heartbeat en el mock");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let heartbeats = heartbeats_log.lock().await;
    let first = &heartbeats[0];

    // Verificaciones de telemetría y metadatos
    assert_eq!(first.node_id, worker_node_id, "UUID de nodo coincide");
    assert_eq!(
        first.advertised_address, advertised_addr,
        "Dirección anunciada coincide"
    );
    assert!(
        first.total_disk_bytes > 0,
        "Capacidad de disco total mayor a cero"
    );
    assert!(
        first.available_disk_bytes > 0,
        "Espacio de disco disponible mayor a cero"
    );
    assert_eq!(first.stored_chunks_count, 0, "Inicialmente 0 bloques");
    assert_eq!(
        first.status,
        NodeStatus::Healthy as i32,
        "Estado inicial Healthy"
    );
    assert!(
        first.timestamp_epoch_ms > 0,
        "Timestamp epoch presente y mayor a cero"
    );

    let _ = shutdown_hb.send(true);
}

#[tokio::test]
async fn test_heartbeat_resilience_and_reconnection() {
    // 1. Obtener un puerto libre pero NO levantar servidor aún
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_addr = listener.local_addr().unwrap();
    drop(listener); // Cerrar listener para que el orquestador esté caído inicialmente

    let temp_dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(StorageEngine::new(temp_dir.path()));

    let config = WorkerConfig {
        storage_dir: temp_dir.path().to_path_buf(),
        bind_addr: "127.0.0.1:50051".parse().unwrap(),
        advertised_address: "127.0.0.1:50051".to_string(),
        orchestrator_url: format!("http://{}", target_addr),
        node_id: "resilient-worker-node".to_string(),
    };

    // Configurar reintentos rápidos (50ms inicial, 150ms max)
    let heartbeat = HeartbeatService::new(config, storage).with_intervals(
        Duration::from_millis(50),
        Duration::from_millis(50),
        Duration::from_millis(150),
    );

    let shutdown_hb = heartbeat.spawn();

    // 2. Dejar correr la tarea mientras el orquestador no existe (debe reintentar sin entrar en pánico)
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 3. Levantar ahora el servidor Mock en el puerto target
    let listener2 = TcpListener::bind(target_addr).await.unwrap();
    let mock = MockOrchestrator::default();
    let heartbeats_log = mock.received_heartbeats.clone();
    let (_addr, shutdown_mock) = spawn_mock_orchestrator(listener2, mock).await;

    // 4. El cliente de heartbeat debe recuperarse y reconectar automáticamente
    let timeout = Duration::from_secs(3);
    let start = std::time::Instant::now();
    loop {
        if heartbeats_log.lock().await.len() >= 1 {
            break;
        }
        if start.elapsed() > timeout {
            panic!("Timeout esperando reconexión automática tras levantar orquestador");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert!(
        heartbeats_log.lock().await.len() >= 1,
        "Se reconectó y despachó al menos 1 latido exitosamente"
    );

    // 5. Simular una nueva caída del orquestador
    let _ = shutdown_mock.send(());
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 6. Verificar que la tarea de fondo sigue viva sin entrar en pánico y se puede apagar limpiamente
    assert!(
        !shutdown_hb.is_closed(),
        "El canal de shutdown sigue activo (la tarea de fondo no murió por pánico)"
    );

    let _ = shutdown_hb.send(true);
}
