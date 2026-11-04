use orchestrator::db::{init_db_pool, NodeRepository};
use sqlx::Row;

#[tokio::test]
async fn test_schema_and_migrations_on_memory_db() {
    // 1. Inicializar base de datos en memoria y ejecutar migraciones embebidas
    let pool = init_db_pool(Some("sqlite::memory:"))
        .await
        .expect("Inicialización de SQLite en memoria y migraciones");

    // 2. Verificar que las cuatro tablas requeridas fueron creadas correctamente
    let rows = sqlx::query(
        r#"
        SELECT name FROM sqlite_master 
        WHERE type = 'table' AND name IN ('nodes', 'files', 'file_versions', 'chunk_replicas')
        ORDER BY name;
        "#,
    )
    .fetch_all(&pool)
    .await
    .expect("Consulta de tablas existentes en sqlite_master");

    let table_names: Vec<String> = rows.into_iter().map(|r| r.get("name")).collect();
    assert_eq!(
        table_names,
        vec![
            "chunk_replicas".to_string(),
            "file_versions".to_string(),
            "files".to_string(),
            "nodes".to_string(),
        ],
        "Todas las tablas del catálogo de metadatos deben estar presentes"
    );

    // 3. Verificar que los índices fueron creados
    let index_rows = sqlx::query(
        r#"
        SELECT name FROM sqlite_master 
        WHERE type = 'index' AND name IN ('idx_nodes_status', 'idx_replicas_lookup')
        ORDER BY name;
        "#,
    )
    .fetch_all(&pool)
    .await
    .expect("Consulta de índices en sqlite_master");

    let index_names: Vec<String> = index_rows.into_iter().map(|r| r.get("name")).collect();
    assert_eq!(
        index_names,
        vec![
            "idx_nodes_status".to_string(),
            "idx_replicas_lookup".to_string(),
        ]
    );
}

#[tokio::test]
async fn test_node_upsert_and_state_transition() {
    let pool = init_db_pool(Some("sqlite::memory:")).await.unwrap();
    let repo = NodeRepository::new(pool);

    let node_id = "node-uuid-worker-01";
    let hostname = "worker-host-linux";
    let initial_address = "192.168.1.100:50051";

    // 1. Primer Heartbeat: Registro inicial del nodo
    repo.upsert_node_heartbeat(
        node_id,
        hostname,
        initial_address,
        1_000_000_000,
        800_000_000,
        "HEALTHY",
    )
    .await
    .expect("Registro inicial del nodo worker");

    let record = repo
        .get_node(node_id)
        .await
        .expect("Consulta de nodo")
        .expect("El nodo debe existir");

    assert_eq!(record.node_id, node_id);
    assert_eq!(record.hostname, hostname);
    assert_eq!(record.network_address, initial_address);
    assert_eq!(record.total_disk_bytes, 1_000_000_000);
    assert_eq!(record.available_disk_bytes, 800_000_000);
    assert_eq!(record.status, "HEALTHY");

    // 2. Segundo Heartbeat: Actualización de métricas (espacio libre disminuye, nueva IP)
    let updated_address = "192.168.1.105:50051";
    repo.upsert_node_heartbeat(
        node_id,
        hostname,
        updated_address,
        1_000_000_000,
        600_000_000,
        "HEALTHY",
    )
    .await
    .expect("Actualización de métricas en segundo heartbeat");

    let updated_record = repo
        .get_node(node_id)
        .await
        .unwrap()
        .expect("Nodo actualizado debe existir");

    assert_eq!(updated_record.network_address, updated_address);
    assert_eq!(updated_record.available_disk_bytes, 600_000_000);

    // 3. Consulta de nodos activos dentro de la ventana de 10 segundos
    let active_nodes = repo
        .get_active_nodes(10)
        .await
        .expect("Consulta de nodos activos");

    assert_eq!(active_nodes.len(), 1);
    assert_eq!(active_nodes[0].node_id, node_id);

    // 4. Marcar nodos expirados (simulando timeout con ventana de 0 segundos negativos en el pasado)
    // Para probar la transición a OFFLINE de forma determinista, actualizamos last_heartbeat_at manualmente a 30s en el pasado
    sqlx::query(
        r#"
        UPDATE nodes 
        SET last_heartbeat_at = datetime('now', '-30 seconds')
        WHERE node_id = ?1;
        "#,
    )
    .bind(node_id)
    .execute(repo.pool())
    .await
    .unwrap();

    let affected = repo
        .mark_offline_nodes(10)
        .await
        .expect("Marcado de nodos inactivos");

    assert_eq!(affected, 1, "Un nodo debió ser marcado como OFFLINE");

    let offline_record = repo.get_node(node_id).await.unwrap().unwrap();
    assert_eq!(offline_record.status, "OFFLINE");

    // Ya no debe figurar en active_nodes
    let active_after_offline = repo.get_active_nodes(10).await.unwrap();
    assert_eq!(active_after_offline.len(), 0);
}

#[tokio::test]
async fn test_foreign_key_integrity() {
    let pool = init_db_pool(Some("sqlite::memory:")).await.unwrap();

    // 1. Intentar insertar una réplica en chunk_replicas apuntando a un nodo y archivo inexistentes
    let invalid_insert = sqlx::query(
        r#"
        INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status)
        VALUES ('non-existent-file', 1, 0, 'non-existent-node', 'dummy_hash', 'COMMITTED');
        "#,
    )
    .execute(&pool)
    .await;

    assert!(
        invalid_insert.is_err(),
        "SQLite debe rechazar la inserción por violación de FOREIGN KEY"
    );

    let err_str = invalid_insert.unwrap_err().to_string();
    assert!(
        err_str.to_lowercase().contains("foreign key"),
        "El mensaje de error debe indicar violación de clave foránea: {}",
        err_str
    );

    // 2. Insertar entidades padre válidas en cascada
    let node_id = "valid-node-1";
    let file_id = "valid-file-1";
    let version = 1;

    // Crear nodo válido
    sqlx::query(
        r#"
        INSERT INTO nodes (node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at)
        VALUES (?1, 'host1', '127.0.0.1:50051', 1000, 1000, 'HEALTHY', CURRENT_TIMESTAMP);
        "#,
    )
    .bind(node_id)
    .execute(&pool)
    .await
    .unwrap();

    // Crear archivo lógico válido
    sqlx::query(
        r#"
        INSERT INTO files (file_id, virtual_path, current_version)
        VALUES (?1, '/docs/report.pdf', 1);
        "#,
    )
    .bind(file_id)
    .execute(&pool)
    .await
    .unwrap();

    // Crear versión de archivo válida
    sqlx::query(
        r#"
        INSERT INTO file_versions (file_id, version_number, total_size_bytes, sha256_digest)
        VALUES (?1, ?2, 65536, 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855');
        "#,
    )
    .bind(file_id)
    .bind(version)
    .execute(&pool)
    .await
    .unwrap();

    // 3. Ahora la inserción en chunk_replicas con claves foráneas válidas debe ser exitosa
    let valid_insert = sqlx::query(
        r#"
        INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status)
        VALUES (?1, ?2, 0, ?3, 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855', 'COMMITTED');
        "#,
    )
    .bind(file_id)
    .bind(version)
    .bind(node_id)
    .execute(&pool)
    .await;

    assert!(
        valid_insert.is_ok(),
        "Inserción válida con claves foráneas existentes debe ser exitosa: {:?}",
        valid_insert.err()
    );

    // 4. Probar borrado en cascada: al eliminar el archivo lógico, deben eliminarse sus versiones y réplicas
    sqlx::query("DELETE FROM files WHERE file_id = ?1;")
        .bind(file_id)
        .execute(&pool)
        .await
        .unwrap();

    let replicas_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM chunk_replicas WHERE file_id = ?1;")
        .bind(file_id)
        .fetch_one(&pool)
        .await
        .unwrap();

    assert_eq!(
        replicas_count, 0,
        "La eliminación del archivo debe purgar en cascada sus réplicas asociadas"
    );
}
