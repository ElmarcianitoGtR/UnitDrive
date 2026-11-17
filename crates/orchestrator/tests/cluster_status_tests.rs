use std::sync::Arc;
use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use orchestrator::cluster::{ClusterHealth, ClusterService, ClusterStatusResponse};
use orchestrator::db::{init_db_pool, NodeRepository};
use orchestrator::delete::DeletePipeline;
use orchestrator::download::DownloadPipeline;
use orchestrator::placement::PlacementEngine;
use orchestrator::upload::UploadPipeline;
use orchestrator::{create_http_router, AppState};
use tower::ServiceExt;
use uuid::Uuid;

async fn setup_test_app() -> (sqlx::SqlitePool, axum::Router) {
    let pool = init_db_pool(Some("sqlite://:memory:"))
        .await
        .expect("Inicialización de SQLite en memoria");

    let node_repo = Arc::new(NodeRepository::new(pool.clone()));
    let placement = Arc::new(PlacementEngine::new(node_repo).with_options(10, false, 0.05));
    let upload = Arc::new(UploadPipeline::with_config(
        pool.clone(),
        placement,
        2,
        64 * 1024 * 1024,
    ));
    let download = Arc::new(DownloadPipeline::new(pool.clone()));
    let delete = Arc::new(DeletePipeline::new(pool.clone()));
    let cluster = Arc::new(ClusterService::new(pool.clone(), 2, 10));

    let state = AppState::new(upload, download, delete, cluster);
    let router = create_http_router(state);

    (pool, router)
}

#[tokio::test]
async fn test_cluster_status_happy_path() {
    let (pool, app) = setup_test_app().await;

    // 1. Registrar 3 workers en estado HEALTHY
    let worker1_id = format!("worker-1-{}", Uuid::new_v4());
    let worker2_id = format!("worker-2-{}", Uuid::new_v4());
    let worker3_id = format!("worker-3-{}", Uuid::new_v4());

    for (nid, host, addr) in [
        (&worker1_id, "host-1", "10.0.0.1:50051"),
        (&worker2_id, "host-2", "10.0.0.2:50051"),
        (&worker3_id, "host-3", "10.0.0.3:50051"),
    ] {
        sqlx::query(
            r#"
            INSERT INTO nodes (node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at)
            VALUES (?1, ?2, ?3, 1000000000, 800000000, 'HEALTHY', CURRENT_TIMESTAMP);
            "#,
        )
        .bind(nid)
        .bind(host)
        .bind(addr)
        .execute(&pool)
        .await
        .unwrap();
    }

    // 2. Insertar un archivo de prueba con 2 versiones y réplicas
    let file_id = "test-doc-cluster";
    sqlx::query(
        r#"
        INSERT INTO files (file_id, virtual_path, current_version)
        VALUES (?1, '/docs/report.pdf', 2);
        "#,
    )
    .bind(file_id)
    .execute(&pool)
    .await
    .unwrap();

    // Versión 1 y Versión 2
    for ver in [1, 2] {
        sqlx::query(
            r#"
            INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest)
            VALUES (?1, ?2, 2048, 'hash_test');
            "#,
        )
        .bind(file_id)
        .bind(ver)
        .execute(&pool)
        .await
        .unwrap();

        // Réplicas asignadas a worker 1 y worker 2
        for nid in [&worker1_id, &worker2_id] {
            sqlx::query(
                r#"
                INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status)
                VALUES (?1, ?2, 0, ?3, 'hash_test', 'COMMITTED');
                "#,
            )
            .bind(file_id)
            .bind(ver)
            .bind(nid)
            .execute(&pool)
            .await
            .unwrap();
        }
    }

    // 3. Invocar GET /api/v1/cluster/status
    let request = Request::builder()
        .method("GET")
        .uri("/api/v1/cluster/status")
        .body(Body::empty())
        .unwrap();

    let response = app.oneshot(request).await.expect("Llamada HTTP falló");

    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .expect("Content-Type presente")
        .to_str()
        .unwrap();
    assert!(content_type.contains("application/json"));

    let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("Lectura de cuerpo");

    let status_resp: ClusterStatusResponse =
        serde_json::from_slice(&body_bytes).expect("Deserialización JSON válida");

    // 4. Verificaciones
    assert_eq!(status_resp.cluster_health, ClusterHealth::Healthy);

    // Capacidad agregada (3 nodos de 1 GB cada uno, 800 MB libres cada uno)
    assert_eq!(status_resp.capacity.total_capacity_bytes, 3_000_000_000);
    assert_eq!(status_resp.capacity.available_capacity_bytes, 2_400_000_000);
    assert_eq!(status_resp.capacity.used_capacity_bytes, 600_000_000);
    assert_eq!(status_resp.capacity.used_pct, 20.0);

    // Métricas del catálogo
    assert_eq!(status_resp.catalog.total_files, 1);
    assert_eq!(status_resp.catalog.total_versions, 2);
    assert_eq!(status_resp.catalog.total_chunk_replicas, 4); // 2 versiones * 2 réplicas
    assert_eq!(status_resp.catalog.pending_purges_count, 0);
    assert_eq!(status_resp.catalog.replication_factor, 2);

    // Detalle de nodos
    assert_eq!(status_resp.nodes.len(), 3);
    for node in &status_resp.nodes {
        assert_eq!(node.status, "HEALTHY");
        assert!(node.is_active);
        assert_eq!(node.total_disk_bytes, 1_000_000_000);
        assert_eq!(node.available_disk_bytes, 800_000_000);
        assert_eq!(node.used_disk_bytes, 200_000_000);
        assert_eq!(node.usage_pct, 20.0);
    }
}

#[tokio::test]
async fn test_cluster_status_degraded_path() {
    let (pool, app) = setup_test_app().await;

    let worker1_id = format!("worker-1-{}", Uuid::new_v4());
    let worker2_id = format!("worker-2-{}", Uuid::new_v4());
    let worker3_id = format!("worker-3-{}", Uuid::new_v4());

    // Worker 1 y 2 están HEALTHY
    for (nid, host, addr) in [
        (&worker1_id, "host-1", "10.0.0.1:50051"),
        (&worker2_id, "host-2", "10.0.0.2:50051"),
    ] {
        sqlx::query(
            r#"
            INSERT INTO nodes (node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at)
            VALUES (?1, ?2, ?3, 1000000000, 800000000, 'HEALTHY', CURRENT_TIMESTAMP);
            "#,
        )
        .bind(nid)
        .bind(host)
        .bind(addr)
        .execute(&pool)
        .await
        .unwrap();
    }

    // Worker 3 está OFFLINE
    sqlx::query(
        r#"
        INSERT INTO nodes (node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at)
        VALUES (?1, 'host-3', '10.0.0.3:50051', 1000000000, 800000000, 'OFFLINE', datetime('now', '-60 seconds'));
        "#,
    )
    .bind(&worker3_id)
    .execute(&pool)
    .await
    .unwrap();

    let request = Request::builder()
        .method("GET")
        .uri("/api/v1/cluster/status")
        .body(Body::empty())
        .unwrap();

    let response = app.oneshot(request).await.expect("Llamada HTTP falló");
    assert_eq!(response.status(), StatusCode::OK);

    let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();

    let status_resp: ClusterStatusResponse = serde_json::from_slice(&body_bytes).unwrap();

    // Verificaciones de estado degradado
    assert_eq!(status_resp.cluster_health, ClusterHealth::Degraded);
    // Solo suma la capacidad de los 2 nodos activos sanos
    assert_eq!(status_resp.capacity.total_capacity_bytes, 2_000_000_000);
    assert_eq!(status_resp.capacity.available_capacity_bytes, 1_600_000_000);

    // Nodo 3 reporta status OFFLINE y no está activo
    let w3 = status_resp.nodes.iter().find(|n| n.node_id == worker3_id).unwrap();
    assert_eq!(w3.status, "OFFLINE");
    assert!(!w3.is_active);
}

#[tokio::test]
async fn test_cluster_status_critical_when_no_healthy_nodes() {
    let (pool, app) = setup_test_app().await;

    let worker_id = format!("worker-down-{}", Uuid::new_v4());
    sqlx::query(
        r#"
        INSERT INTO nodes (node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at)
        VALUES (?1, 'host-down', '10.0.0.1:50051', 1000000000, 800000000, 'OFFLINE', datetime('now', '-100 seconds'));
        "#,
    )
    .bind(&worker_id)
    .execute(&pool)
    .await
    .unwrap();

    let request = Request::builder()
        .method("GET")
        .uri("/api/v1/cluster/status")
        .body(Body::empty())
        .unwrap();

    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let status_resp: ClusterStatusResponse = serde_json::from_slice(&body_bytes).unwrap();

    assert_eq!(status_resp.cluster_health, ClusterHealth::Critical);
    assert_eq!(status_resp.capacity.total_capacity_bytes, 0);
    assert_eq!(status_resp.capacity.available_capacity_bytes, 0);
}
