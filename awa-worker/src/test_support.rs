//! Helpers shared by this crate's unit tests.

use sqlx::PgPool;

/// Migrate the database and put it on the canonical engine, as a 0.6 database
/// is before its storage transition. A new database starts on queue storage.
pub(crate) async fn migrate_to_canonical(pool: &PgPool) {
    awa_model::migrations::run(pool).await.expect("migrate");
    sqlx::raw_sql(
        "UPDATE awa.storage_transition_state
         SET current_engine = 'canonical', prepared_engine = NULL, state = 'canonical',
             details = '{}'::jsonb, finalized_at = NULL;
         DELETE FROM awa.runtime_storage_backends;",
    )
    .execute(pool)
    .await
    .expect("reset to the canonical engine");
}
