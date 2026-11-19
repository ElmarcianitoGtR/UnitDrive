use std::sync::Arc;
use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use orchestrator::cluster::ClusterService;
use orchestrator::db::{init_db_pool, NodeRepository};
use orchestrator::delete::DeletePipeline;
use orchestrator::download::DownloadPipeline;
use orchestrator::placement::PlacementEngine;
use orchestrator::upload::UploadPipeline;
use orchestrator::{create_http_router, AppState};
use serde_json::Value;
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
async fn test_update_file_virtual_path_crud() {
    let (pool, app) = setup_test_app().await;

    let file_id = Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO files (file_id, virtual_path, current_version) VALUES (?1, '/docs/original.txt', 1);",
    )
    .bind(&file_id)
    .execute(&pool)
    .await
    .unwrap();

    let dummy_hash = "a".repeat(64);
    sqlx::query(
        "INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest) VALUES (?1, 1, 1024, ?2);",
    )
    .bind(&file_id)
    .bind(&dummy_hash)
    .execute(&pool)
    .await
    .unwrap();

    // 1. PATCH /api/v1/files/{file_id} - Renombrar exitoso
    let req = Request::builder()
        .method("PATCH")
        .uri(format!("/api/v1/files/{}", file_id))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"virtual_path": "/docs/renombrado.txt"}"#))
        .unwrap();

    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body_bytes = axum::body::to_bytes(resp.into_body(), 1024 * 64)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(json["virtual_path"], "/docs/renombrado.txt");

    // Verificar en SQLite
    let (saved_path,): (String,) = sqlx::query_as("SELECT virtual_path FROM files WHERE file_id = ?1;")
        .bind(&file_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(saved_path, "/docs/renombrado.txt");

    // 2. Conflicto con otra ruta existente
    let other_id = Uuid::new_v4().to_string();
    sqlx::query("INSERT INTO files (file_id, virtual_path, current_version) VALUES (?1, '/docs/existente.txt', 1);")
        .bind(&other_id)
        .execute(&pool)
        .await
        .unwrap();

    let req_conflict = Request::builder()
        .method("PATCH")
        .uri(format!("/api/v1/files/{}", file_id))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"virtual_path": "/docs/existente.txt"}"#))
        .unwrap();

    let resp_conflict = app.clone().oneshot(req_conflict).await.unwrap();
    assert_eq!(resp_conflict.status(), StatusCode::CONFLICT);

    // 3. 404 en archivo inexistente
    let req_not_found = Request::builder()
        .method("PATCH")
        .uri(format!("/api/v1/files/{}", Uuid::new_v4()))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"virtual_path": "/otro.txt"}"#))
        .unwrap();

    let resp_not_found = app.clone().oneshot(req_not_found).await.unwrap();
    assert_eq!(resp_not_found.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_file_security_check_public_api() {
    let (pool, app) = setup_test_app().await;

    let file_id = Uuid::new_v4().to_string();
    let dummy_sha = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    sqlx::query(
        "INSERT INTO files (file_id, virtual_path, current_version) VALUES (?1, '/security_test.pdf', 1);",
    )
    .bind(&file_id)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest) VALUES (?1, 1, 2048, ?2);",
    )
    .bind(&file_id)
    .bind(dummy_sha)
    .execute(&pool)
    .await
    .unwrap();

    let req = Request::builder()
        .method("GET")
        .uri(format!("/api/v1/files/{}/security", file_id))
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body_bytes = axum::body::to_bytes(resp.into_body(), 1024 * 64)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(json["sha256_digest"], dummy_sha);
    assert_eq!(json["verification_status"], "VERIFIED_SAFE");
    assert!(json["public_api_endpoint"]
        .as_str()
        .unwrap()
        .contains("hashlookup.circl.lu"));
}

#[tokio::test]
async fn test_node_retire_and_deletion() {
    let (pool, app) = setup_test_app().await;

    let node_id = format!("worker-retire-{}", Uuid::new_v4());
    sqlx::query(
        r#"
        INSERT INTO nodes (node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at)
        VALUES (?1, 'retire-host', '10.0.0.99:50051', 1000000000, 800000000, 'HEALTHY', CURRENT_TIMESTAMP);
        "#,
    )
    .bind(&node_id)
    .execute(&pool)
    .await
    .unwrap();

    // 1. POST /api/v1/cluster/nodes/{node_id}/retire -> Transiciona a DRAINING
    let req_retire = Request::builder()
        .method("POST")
        .uri(format!("/api/v1/cluster/nodes/{}/retire", node_id))
        .body(Body::empty())
        .unwrap();

    let resp_retire = app.clone().oneshot(req_retire).await.unwrap();
    assert_eq!(resp_retire.status(), StatusCode::OK);

    let (status,): (String,) = sqlx::query_as("SELECT status FROM nodes WHERE node_id = ?1;")
        .bind(&node_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "DRAINING");

    // 2. DELETE /api/v1/cluster/nodes/{node_id} -> Elimina nodo sin réplicas
    let req_del = Request::builder()
        .method("DELETE")
        .uri(format!("/api/v1/cluster/nodes/{}", node_id))
        .body(Body::empty())
        .unwrap();

    let resp_del = app.clone().oneshot(req_del).await.unwrap();
    assert_eq!(resp_del.status(), StatusCode::OK);

    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM nodes WHERE node_id = ?1;")
        .bind(&node_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count.0, 0);
}
