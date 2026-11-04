pub mod nodes;

pub use nodes::{NodeRecord, NodeRepository};

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::SqlitePool;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;
use tracing::info;

/// Inicializa el pool de conexiones a SQLite aplicando las directivas PRAGMA recomendadas
/// (WAL mode, synchronous NORMAL, busy timeout de 5s e integridad referencial) y ejecuta las migraciones.
pub async fn init_db_pool(
    database_url_override: Option<&str>,
) -> Result<SqlitePool, Box<dyn std::error::Error + Send + Sync>> {
    let database_url = database_url_override
        .map(String::from)
        .or_else(|| std::env::var("DFS_DATABASE_URL").ok())
        .unwrap_or_else(|| "sqlite://./data/metadata.db?mode=rwc".to_string());

    let is_memory = database_url.contains(":memory:");

    // Si es una ruta a disco, asegurar que el directorio padre exista
    if !is_memory {
        let clean_path = database_url
            .trim_start_matches("sqlite://")
            .split('?')
            .next()
            .unwrap_or("");

        if let Some(parent) = Path::new(clean_path).parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent).await?;
            }
        }
    }

    let mut options = SqliteConnectOptions::from_str(&database_url)?
        .create_if_missing(true)
        .busy_timeout(Duration::from_millis(5000))
        .foreign_keys(true);

    // Activar WAL y sincronización normal solo en bases de datos respaldadas en disco
    if !is_memory {
        options = options
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal);
    }

    let pool = SqlitePoolOptions::new()
        .max_connections(20)
        .connect_with(options)
        .await?;

    info!(url = %database_url, "Ejecutando migraciones de base de datos embebidas");
    sqlx::migrate!("./migrations").run(&pool).await?;
    info!("Migraciones aplicadas exitosamente.");

    Ok(pool)
}
