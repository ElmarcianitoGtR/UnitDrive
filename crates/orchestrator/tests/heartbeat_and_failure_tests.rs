use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use common::{
    orchestrator_service_client::OrchestratorServiceClient,
    orchestrator_service_server::OrchestratorServiceServer,
    HeartbeatRequest, NodeStatus,
};
use orchestrator::{
    init_db_pool, FailureDetector, NodeRepository, OrchestratorServiceImpl,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

/// Levanta un servidor gRPC efímero del Orquestador respaldado por SQLite en memoria.
async fn spawn_test_orchestrator() -> (
    SocketAddr,
    Arc<NodeRepository>,
    tokio::sync::oneshot::Sender<()>,
) {
    let pool = init_db_pool(Some("sqlite::memory:"))
        .await
        .expect("Base de datos SQLite en memoria para tests");
    let node_repo = Arc::new(NodeRepository::new(pool));
    let service = OrchestratorServiceImpl::new(node_repo.clone());

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Binding en puerto efímero");
    let addr = listener.local_addr().expect("Dirección local");

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        Server::builder()
            .add_service(OrchestratorServiceServer::new(service))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("Servidor gRPC del Orquestador");
    });

    (addr, node_repo, shutdown_tx)
}

#[tokio::test]
async fn test_grpc_heartbeat_registration_and_persistence() {
    let (addr, repo, _shutdown) = spawn_test_orchestrator().await;

    let mut client = OrchestratorServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Conexión del cliente gRPC al orquestador");

    let node_id = "worker-grpc-test-01";
    let advertised_address = "192.168.1.200:50051";

    let request = HeartbeatRequest {
        node_id: node_id.to_string(),
        status: NodeStatus::Healthy as i32,
        total_disk_bytes: 500_000_000_000,
        available_disk_bytes: 400_000_000_000,
        stored_chunks_count: 42,
        cpu_usage_pct: 12.5,
        timestamp_epoch_ms: 1700000000000,
        advertised_address: advertised_address.to_string(),
    };

    let response = client
        .send_heartbeat(tonic::Request::new(request))
        .await
        .expect("Llamada gRPC send_heartbeat")
        .into_inner();

    // 1. Validar respuesta gRPC
    assert!(
        response.acknowledged,
        "El orquestador debe confirmar la recepción del heartbeat"
    );
    assert!(
        response.server_time_epoch_ms > 0,
        "El orquestador debe devolver el timestamp del servidor"
    );
    assert!(
        !response.trigger_full_sync,
        "No se solicitó sincronización forzada"
    );

    // 2. Corroborar persistencia en base de datos SQLite
    let node_record = repo
        .get_node(node_id)
        .await
        .expect("Consulta en base de datos")
        .expect("El registro del nodo debe existir");

    assert_eq!(node_record.node_id, node_id);
    assert_eq!(node_record.network_address, advertised_address);
    assert_eq!(node_record.total_disk_bytes, 500_000_000_000);
    assert_eq!(node_record.available_disk_bytes, 400_000_000_000);
    assert_eq!(node_record.status, "HEALTHY");
}

#[tokio::test]
async fn test_failure_detection_lifecycle() {
    let (addr, repo, _shutdown) = spawn_test_orchestrator().await;

    let mut client = OrchestratorServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Conexión gRPC");

    let node_id = "worker-lifecycle-node-99";
    let advertised_address = "192.168.1.99:50051";

    // 1. Registrar nodo mediante latido gRPC
    let initial_request = HeartbeatRequest {
        node_id: node_id.to_string(),
        status: NodeStatus::Healthy as i32,
        total_disk_bytes: 200_000_000_000,
        available_disk_bytes: 180_000_000_000,
        stored_chunks_count: 5,
        cpu_usage_pct: 5.0,
        timestamp_epoch_ms: 1700000000000,
        advertised_address: advertised_address.to_string(),
    };

    client
        .send_heartbeat(tonic::Request::new(initial_request))
        .await
        .expect("Heartbeat inicial");

    let record = repo.get_node(node_id).await.unwrap().unwrap();
    assert_eq!(record.status, "HEALTHY");

    // 2. Forzar artificialmente la fecha de su último latido a más de 12 segundos atrás
    sqlx::query(
        r#"
        UPDATE nodes 
        SET last_heartbeat_at = datetime('now', '-15 seconds')
        WHERE node_id = ?1;
        "#,
    )
    .bind(node_id)
    .execute(repo.pool())
    .await
    .expect("Actualización de last_heartbeat_at al pasado");

    // 3. Ejecutar una pasada del detector de fallos (umbral de 10 segundos)
    let detector = FailureDetector::new(repo.clone(), 10);
    let marked_offline = detector.tick().await.expect("Auditoría de detector de fallos");

    assert_eq!(marked_offline, 1, "El nodo debió ser detectado como caído");

    let offline_record = repo.get_node(node_id).await.unwrap().unwrap();
    assert_eq!(
        offline_record.status, "OFFLINE",
        "El estado del nodo debe haber transitado a OFFLINE"
    );

    // 4. Enviar un nuevo latido desde el cliente gRPC para simular reconexión/reanudación
    let revival_request = HeartbeatRequest {
        node_id: node_id.to_string(),
        status: NodeStatus::Healthy as i32,
        total_disk_bytes: 200_000_000_000,
        available_disk_bytes: 175_000_000_000,
        stored_chunks_count: 6,
        cpu_usage_pct: 8.0,
        timestamp_epoch_ms: 1700000020000,
        advertised_address: advertised_address.to_string(),
    };

    client
        .send_heartbeat(tonic::Request::new(revival_request))
        .await
        .expect("Heartbeat de reactivación");

    // Corroborar que el nodo se recuperó a HEALTHY
    let revived_record = repo.get_node(node_id).await.unwrap().unwrap();
    assert_eq!(
        revived_record.status, "HEALTHY",
        "El nodo debe haber vuelto a estado HEALTHY tras el nuevo latido"
    );
    assert_eq!(revived_record.available_disk_bytes, 175_000_000_000);

    // 5. Verificar que el detector en bucle background (spawn) opera continuamente
    let background_detector = FailureDetector::new(repo.clone(), 1)
        .with_check_interval(Duration::from_millis(50));
    let shutdown_detector = background_detector.spawn();

    // Provocar expiración inmediata en la DB
    sqlx::query(
        r#"
        UPDATE nodes 
        SET last_heartbeat_at = datetime('now', '-5 seconds')
        WHERE node_id = ?1;
        "#,
    )
    .bind(node_id)
    .execute(repo.pool())
    .await
    .unwrap();

    // Esperar a que la tarea en background audite y actualice
    let timeout = Duration::from_secs(2);
    let start = std::time::Instant::now();
    loop {
        let current = repo.get_node(node_id).await.unwrap().unwrap();
        if current.status == "OFFLINE" {
            break;
        }
        if start.elapsed() > timeout {
            panic!("Timeout esperando que el detector en background marque OFFLINE");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = shutdown_detector.send(true);
}
