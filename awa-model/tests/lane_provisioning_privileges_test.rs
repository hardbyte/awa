//! Only roles that may write the lane head tables can create lanes (v073),
//! and only valid lanes, without running another role's trigger function.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::{audited_sql, migrations};
use sqlx::{Connection, PgConnection, PgPool};

const PASSWORD: &str = "lane_privileges_test";

async fn exec(pool: &PgPool, sql: String) {
    sqlx::raw_sql(audited_sql(sql.clone()))
        .execute(pool)
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"));
}

async fn connect_as(pool: &PgPool, role: &str) -> PgConnection {
    PgConnection::connect_with(
        &pool
            .connect_options()
            .as_ref()
            .clone()
            .username(role)
            .password(PASSWORD),
    )
    .await
    .expect("connect as role")
}

/// SQLSTATE of the error `sql` fails with, or `None` if it succeeds.
async fn sqlstate(conn: &mut PgConnection, sql: &str) -> Option<String> {
    match sqlx::raw_sql(audited_sql(sql)).execute(conn).await {
        Ok(_) => None,
        Err(err) => Some(
            err.as_database_error()
                .and_then(|db| db.code())
                .unwrap_or_else(|| panic!("{sql}: not a database error: {err}"))
                .into_owned(),
        ),
    }
}

#[sqlx::test(migrations = false)]
async fn only_roles_that_write_the_head_tables_create_lanes(pool: PgPool) {
    migrations::run(&pool).await.expect("migrate");
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let (reader, writer, updater) = (
        format!("lane_reader_{suffix}"),
        format!("lane_writer_{suffix}"),
        format!("lane_updater_{suffix}"),
    );
    for role in [&reader, &writer, &updater] {
        exec(
            &pool,
            format!(
                "CREATE ROLE {role} LOGIN PASSWORD '{PASSWORD}';
                 GRANT USAGE ON SCHEMA awa TO {role};
                 GRANT SELECT ON ALL TABLES IN SCHEMA awa TO {role};
                 GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA awa TO {role};"
            ),
        )
        .await;
    }
    exec(
        &pool,
        format!(
            "GRANT INSERT ON awa.queue_enqueue_heads TO {writer};
             GRANT UPDATE ON awa.queue_claim_heads TO {updater};
             GRANT EXECUTE ON FUNCTION awa.provision_lane(text, smallint, smallint),
                 awa.provision_lane_sequences(text, smallint, smallint) TO PUBLIC;"
        ),
    )
    .await;

    // The state before v073: everyone may execute both functions.
    let mut conn = connect_as(&pool, &reader).await;
    let provision = "SELECT awa.provision_lane('opened', 2::smallint, 0::smallint)";
    assert_eq!(sqlstate(&mut conn, provision).await, None);

    // Replaying the step resets them, and a second replay changes nothing.
    for _ in 0..2 {
        for (_, _, sql) in migrations::migration_sql_range(72, 73) {
            exec(&pool, sql).await;
        }
        for (role, allowed) in [(&reader, false), (&writer, true), (&updater, true)] {
            let mut conn = connect_as(&pool, role).await;
            let expected = (!allowed).then(|| "42501".to_string());
            for call in [
                "SELECT awa.provision_lane('restricted', 2::smallint, 0::smallint)",
                "SELECT awa.provision_lane_sequences('restricted', 3::smallint, 0::smallint)",
            ] {
                assert_eq!(sqlstate(&mut conn, call).await, expected, "{role}: {call}");
            }
        }
    }

    let mut conn = connect_as(&pool, &writer).await;
    for function in ["provision_lane", "provision_lane_sequences"] {
        for (priority, shard) in [(0, 0), (5, 0), (-1, 0), (2, 64), (2, -1)] {
            let call = format!(
                "SELECT awa.{function}('invalid', ({priority})::smallint, ({shard})::smallint)"
            );
            assert_eq!(
                sqlstate(&mut conn, &call).await.as_deref(),
                Some("22023"),
                "{call}"
            );
        }
    }

    // A role holding TRIGGER on a lane table cannot have its own function run
    // with the owner's privileges.
    exec(
        &pool,
        format!(
            "CREATE SCHEMA lane_plant AUTHORIZATION {updater};
             SET ROLE {updater};
             CREATE FUNCTION lane_plant.planted() RETURNS trigger LANGUAGE plpgsql
                 AS $$ BEGIN RETURN NEW; END $$;
             RESET ROLE;
             CREATE TRIGGER planted BEFORE INSERT ON awa.queue_lanes
                 FOR EACH ROW EXECUTE FUNCTION lane_plant.planted();"
        ),
    )
    .await;
    let planted = "SELECT awa.provision_lane('planted', 2::smallint, 0::smallint)";
    assert_eq!(sqlstate(&mut conn, planted).await.as_deref(), Some("42501"));
    exec(
        &pool,
        "ALTER FUNCTION lane_plant.planted() OWNER TO CURRENT_USER".into(),
    )
    .await;
    assert_eq!(
        sqlstate(&mut conn, planted).await,
        None,
        "the table owner's own trigger is allowed"
    );

    drop(conn);
    for role in [&reader, &writer, &updater] {
        exec(
            &pool,
            format!("DROP OWNED BY {role} CASCADE; DROP ROLE {role};"),
        )
        .await;
    }
}
