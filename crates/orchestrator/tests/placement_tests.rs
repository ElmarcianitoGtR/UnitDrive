use std::sync::Arc;
use orchestrator::db::{init_db_pool, NodeRepository};
use orchestrator::placement::{PlacementEngine, PlacementError};

/// Helper para inicializar base de datos en memoria y repositorio de nodos.
async fn setup_test_engine() -> (Arc<NodeRepository>, PlacementEngine) {
    let pool = init_db_pool(Some("sqlite::memory:"))
        .await
        .expect("Inicialización de SQLite en memoria");
    let repo = Arc::new(NodeRepository::new(pool));
    let engine = PlacementEngine::new(repo.clone());
    (repo, engine)
}

#[tokio::test]
async fn test_proportional_balancing_and_tie_breaking() {
    let (repo, engine) = setup_test_engine().await;
    let engine = engine.with_options(10, false, 0.05);

    // 1. Registrar tres nodos con diferentes tamaños y porcentajes de ocupación:
    // Nodo A: 100 GB total, 50 GB libre (50% libre)
    repo.upsert_node_heartbeat(
        "node-A",
        "host-a",
        "10.0.0.1:50051",
        100_000_000_000,
        50_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    // Nodo B: 1000 GB total, 800 GB libre (80% libre) -> Debe ser elegido 1º
    repo.upsert_node_heartbeat(
        "node-B",
        "host-b",
        "10.0.0.2:50051",
        1_000_000_000_000,
        800_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    // Nodo C: 500 GB total, 100 GB libre (20% libre) -> Debe ser elegido 3º
    repo.upsert_node_heartbeat(
        "node-C",
        "host-c",
        "10.0.0.3:50051",
        500_000_000_000,
        100_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    // 2. Solicitar 3 réplicas para un bloque de 64 KB
    let selected = engine
        .select_nodes_for_chunk(3, 64 * 1024, &[])
        .await
        .expect("Selección de nodos exitosa");

    assert_eq!(selected.len(), 3);
    assert_eq!(
        selected[0].node_id, "node-B",
        "El nodo con mayor proporción libre (80%) debe seleccionarse primero"
    );
    assert_eq!(
        selected[1].node_id, "node-A",
        "El nodo con 50% libre debe seleccionarse segundo"
    );
    assert_eq!(
        selected[2].node_id, "node-C",
        "El nodo con menor proporción (20%) debe seleccionarse al final"
    );

    // 3. Probar desempate: Agregar Nodo D con mismo ratio que Nodo A (50%), pero mayor espacio absoluto
    // Nodo D: 500 GB total, 250 GB libre (50% libre) vs Nodo A (50 GB libre)
    repo.upsert_node_heartbeat(
        "node-D",
        "host-d",
        "10.0.0.4:50051",
        500_000_000_000,
        250_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    let selected_tie = engine
        .select_nodes_for_chunk(4, 64 * 1024, &[])
        .await
        .unwrap();

    // El orden debe ser: B (80%), D (50% de 500GB), A (50% de 100GB), C (20%)
    assert_eq!(selected_tie[0].node_id, "node-B");
    assert_eq!(
        selected_tie[1].node_id, "node-D",
        "Ante empate de ratio (50%), debe desempatar por mayor espacio absoluto (250GB vs 50GB)"
    );
    assert_eq!(selected_tie[2].node_id, "node-A");
    assert_eq!(selected_tie[3].node_id, "node-C");
}

#[tokio::test]
async fn test_anti_affinity_and_node_exclusion() {
    let (repo, engine) = setup_test_engine().await;
    // enforce_host_diversity = true
    let engine = engine.with_options(10, true, 0.05);

    // Nodo 1: Host 192.168.1.10 (80% libre)
    repo.upsert_node_heartbeat(
        "node-1",
        "server-1",
        "192.168.1.10:50051",
        100_000_000_000,
        80_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    // Nodo 2: Mismo Host 192.168.1.10 pero puerto distinto (75% libre)
    repo.upsert_node_heartbeat(
        "node-2",
        "server-1",
        "192.168.1.10:50052",
        100_000_000_000,
        75_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    // Nodo 3: Host 192.168.1.20 (70% libre)
    repo.upsert_node_heartbeat(
        "node-3",
        "server-2",
        "192.168.1.20:50051",
        100_000_000_000,
        70_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    // Nodo 4: Host 192.168.1.30 (60% libre)
    repo.upsert_node_heartbeat(
        "node-4",
        "server-3",
        "192.168.1.30:50051",
        100_000_000_000,
        60_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    // 1. Solicitar 2 réplicas con anti-afinidad activa
    let selected = engine
        .select_nodes_for_chunk(2, 1024, &[])
        .await
        .expect("Selección con anti-afinidad");

    assert_eq!(selected.len(), 2);
    assert_eq!(selected[0].node_id, "node-1");
    // Nodo 2 debe ser omitido porque comparte host 192.168.1.10 con Nodo 1
    assert_eq!(
        selected[1].node_id, "node-3",
        "Debe elegir node-3 en lugar de node-2 para dispersar réplicas en hosts distintos"
    );

    // 2. Probar exclusión explícita (exclude_node_ids)
    let exclude = vec!["node-1".to_string()];
    let selected_excluded = engine
        .select_nodes_for_chunk(2, 1024, &exclude)
        .await
        .expect("Selección con exclusión");

    assert_eq!(selected_excluded.len(), 2);
    // Como node-1 está excluido, ahora node-2 es elegible como primer candidato de 192.168.1.10
    assert_eq!(selected_excluded[0].node_id, "node-2");
    assert_eq!(selected_excluded[1].node_id, "node-3");
}

#[tokio::test]
async fn test_capacity_and_degraded_nodes_rejection() {
    let (repo, engine) = setup_test_engine().await;
    let engine = engine.with_options(10, false, 0.05);

    // Nodo 1: HEALTHY y con suficiente espacio (50 GB de 100 GB)
    repo.upsert_node_heartbeat(
        "node-healthy-1",
        "host-1",
        "10.0.0.1:50051",
        100_000_000_000,
        50_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    // Nodo 2: DEGRADED (reportado por poco disco o alta carga)
    repo.upsert_node_heartbeat(
        "node-degraded-2",
        "host-2",
        "10.0.0.2:50051",
        100_000_000_000,
        4_000_000_000, // 4% libre (< 5% margen)
        "DEGRADED",
    )
    .await
    .unwrap();

    // Nodo 3: Registrado en HEALTHY pero con latido expirado (hace 30 segundos)
    repo.upsert_node_heartbeat(
        "node-expired-3",
        "host-3",
        "10.0.0.3:50051",
        100_000_000_000,
        80_000_000_000,
        "HEALTHY",
    )
    .await
    .unwrap();

    sqlx::query(
        "UPDATE nodes SET last_heartbeat_at = datetime('now', '-30 seconds') WHERE node_id = 'node-expired-3';",
    )
    .execute(repo.pool())
    .await
    .unwrap();

    // 1. Solicitar 1 réplica para un chunk de 10 MB -> Debe elegir exitosamente el único nodo sano activo (Nodo 1)
    let selected_one = engine
        .select_nodes_for_chunk(1, 10 * 1024 * 1024, &[])
        .await
        .expect("Selección de 1 nodo sano");

    assert_eq!(selected_one.len(), 1);
    assert_eq!(selected_one[0].node_id, "node-healthy-1");

    // 2. Solicitar 2 réplicas -> Debe fallar limpiamente con InsufficientHealthyNodes
    let err_two = engine
        .select_nodes_for_chunk(2, 10 * 1024 * 1024, &[])
        .await
        .expect_err("Debe fallar por falta de nodos suficientes");

    match err_two {
        PlacementError::InsufficientHealthyNodes {
            requested,
            available,
            ..
        } => {
            assert_eq!(requested, 2);
            assert_eq!(available, 1);
        }
        other => panic!("Error inesperado: {:?}", other),
    }

    // 3. Solicitar un chunk enorme (60 GB) que sobrepase la capacidad libre de Nodo 1 (50 GB)
    let err_huge = engine
        .select_nodes_for_chunk(1, 60_000_000_000, &[])
        .await
        .expect_err("Debe rechazar por falta de espacio físico");

    match err_huge {
        PlacementError::InsufficientHealthyNodes {
            requested,
            available,
            ..
        } => {
            assert_eq!(requested, 1);
            assert_eq!(available, 0);
        }
        other => panic!("Error inesperado: {:?}", other),
    }
}
