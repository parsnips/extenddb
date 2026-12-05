// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! A write that read the catalog before a GSI or a vector index existed and wrote
//! its item after the index's backfill had passed it.
//!
//! The catalog and the data tables are separate databases, so nothing in the
//! write's transaction can tell it about the new index. The write notices that it
//! was slow and queues a repair: inside its transaction when it has one, after
//! the statement when it wrote without one. This file uses a test hook that makes
//! every write pause at a chosen point, which is process-wide, so it is a test
//! binary of its own.
//!
//! Each test builds its own throwaway database, applies the shipped migrations
//! to it, and drops it when it passes. A failing test leaves its database behind
//! on purpose, named `eddb_gsis_*`, so the state that failed can be inspected.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, a base URL with no database
//! component (for example `postgresql://postgres@127.0.0.1:5432`), pointing at a
//! server whose role may create and drop databases. Without it every test here
//! reports a skip and passes, the same convention the wire suites use.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, BillingMode, CreateTableInput, Item, KeySchemaElement,
    KeyType, ScalarAttributeType, TableKeyInfo, UpdateTableInput,
};
use extenddb_storage::{DataEngine, TableEngine};
use extenddb_storage_postgres::{
    PauseWrites, PostgresConfig, PostgresEngine, pause_writes_for_tests,
};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

const ACCOUNT: &str = "123456789012";
const REGION: &str = "us-east-1";
const TABLE: &str = "t_gsi_online_build";

struct Scratch {
    engine: PostgresEngine,
    /// Whether the server has pgvector.
    vectors: bool,
    db: PgPool,
    admin: PgPool,
    db_name: String,
}

impl Scratch {
    async fn cleanup(self) {
        let Scratch {
            engine,
            db,
            admin,
            db_name,
            ..
        } = self;
        drop(engine);
        db.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS \"{db_name}\" WITH (FORCE)"
        )))
        .execute(&admin)
        .await
        .expect("drop the scratch database");
        admin.close().await;
    }
}

/// The server's base URL, or `None` to skip. With `EXTENDDB_TEST_PG_REQUIRED`
/// set to any value but `0`, a job that must reach a server fails here
/// instead.
fn base_conn() -> Option<String> {
    let conn = std::env::var("EXTENDDB_TEST_PG_CONNECTION_STRING").unwrap_or_default();
    if conn.trim().is_empty() {
        let required =
            std::env::var("EXTENDDB_TEST_PG_REQUIRED").is_ok_and(|v| !v.is_empty() && v != "0");
        assert!(
            !required,
            "EXTENDDB_TEST_PG_CONNECTION_STRING is not set, and EXTENDDB_TEST_PG_REQUIRED says \
             this job must reach a PostgreSQL server"
        );
        return None;
    }
    Some(conn.trim_end_matches('/').to_owned())
}

fn shipped_migrations() -> Vec<String> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut out = Vec::new();
    for dir in ["migrations", "data_migrations"] {
        let mut files: Vec<_> = std::fs::read_dir(root.join(dir))
            .expect("read the migrations directory")
            .map(|e| e.expect("directory entry").path())
            .filter(|p| p.extension().is_some_and(|e| e == "sql"))
            .collect();
        files.sort();
        for f in files {
            out.push(std::fs::read_to_string(&f).expect("read a migration file"));
        }
    }
    out
}

fn skip(test: &str) {
    eprintln!(
        "SKIP {test}: EXTENDDB_TEST_PG_CONNECTION_STRING is not set, so there is no PostgreSQL \
         to build a scratch catalog in."
    );
}

async fn scratch() -> Scratch {
    let base = base_conn().expect("caller checks base_conn() first");
    let db_name = format!("eddb_gsis_{}", uuid::Uuid::new_v4().simple())[..24].to_owned();
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!("{base}/postgres"))
        .await
        .expect("connect to the postgres maintenance database");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE \"{db_name}\""
    )))
    .execute(&admin)
    .await
    .expect("create the scratch database");
    let url = format!("{base}/{db_name}");
    let db = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to the scratch database");
    // One scratch database stands in for both the catalog and the data database.
    for sql in shipped_migrations() {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&db)
            .await
            .expect("apply a shipped migration");
    }
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0') \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(&db)
    .await
    .expect("pin the control-plane delay to zero");
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES ($1, $2)")
        .bind(ACCOUNT)
        .bind(format!("acct-{db_name}"))
        .execute(&db)
        .await
        .expect("seed the account row");
    // For the vector case below; a server without pgvector skips it.
    let vectors = sqlx::query("CREATE EXTENSION IF NOT EXISTS vector")
        .execute(&db)
        .await
        .is_ok();
    let engine = PostgresEngine::new(
        &PostgresConfig {
            connection_string: url,
            pool_size: 10,
            max_item_size_bytes: 400_000,
        },
        REGION,
    )
    .await
    .expect("open a PostgresEngine on the scratch database")
    .start_gsi_workers();
    Scratch {
        engine,
        vectors,
        db,
        admin,
        db_name,
    }
}

async fn create_table(s: &Scratch) -> TableKeyInfo {
    s.engine
        .create_table(
            ACCOUNT,
            CreateTableInput {
                table_name: TABLE.to_owned(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".to_owned(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".to_owned(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".to_owned(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".to_owned(),
                        attribute_type: ScalarAttributeType::N,
                    },
                ],
                billing_mode: Some(BillingMode::PayPerRequest),
                ..Default::default()
            },
        )
        .await
        .expect("create the table");
    s.engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("read the key info")
}

/// Add GSI `gidx` keyed on `g` (S) and, when `range`, `r` (N).
async fn add_gsi(s: &Scratch, range: bool) {
    let mut defs = vec![serde_json::json!({"AttributeName": "g", "AttributeType": "S"})];
    let mut schema = vec![serde_json::json!({"AttributeName": "g", "KeyType": "HASH"})];
    if range {
        defs.push(serde_json::json!({"AttributeName": "r", "AttributeType": "N"}));
        schema.push(serde_json::json!({"AttributeName": "r", "KeyType": "RANGE"}));
    }
    let input: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": TABLE,
        "AttributeDefinitions": defs,
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "gidx",
            "KeySchema": schema,
            "Projection": {"ProjectionType": "ALL"},
        }}],
    }))
    .expect("build the UpdateTable input");
    s.engine
        .update_table(ACCOUNT, input)
        .await
        .expect("add the GSI");
}

fn item(n: u32, g: Option<&str>, r: Option<u32>) -> Item {
    let mut it = BTreeMap::from([
        ("pk".to_owned(), AttributeValue::S(format!("p{}", n % 5))),
        ("sk".to_owned(), AttributeValue::N(n.to_string())),
    ]);
    if let Some(g) = g {
        it.insert("g".to_owned(), AttributeValue::S(g.to_owned()));
    }
    if let Some(r) = r {
        it.insert("r".to_owned(), AttributeValue::N(r.to_string()));
    }
    it
}

async fn put(s: &Scratch, key_info: &TableKeyInfo, it: Item) {
    s.engine
        .put_item(key_info, it, false, None, &ExpressionMaps::default(), None)
        .await
        .expect("put");
}

async fn ids(db: &PgPool) -> (String, String, String) {
    sqlx::query_as(
        "SELECT t.table_id, i.index_id, i.index_status FROM tables t \
         JOIN indexes i ON i.table_id = t.table_id \
         WHERE t.table_name = $1 AND i.index_name = 'gidx'",
    )
    .bind(TABLE)
    .fetch_one(db)
    .await
    .expect("look up the ids")
}

/// `(base_pk, base_sk, g)` for every row of the index.
async fn index_rows(db: &PgPool, index_id: &str) -> BTreeSet<(String, String, String)> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT base_pk, base_sk_n::text, pk FROM \"_ddb_{index_id}\""
    )))
    .fetch_all(db)
    .await
    .expect("read the index table");
    rows.into_iter().collect()
}

/// `(pk, sk, g)` for every base item carrying `g`.
async fn expected_rows(db: &PgPool, table_id: &str) -> BTreeSet<(String, String, String)> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT pk, sk_n::text, item_data->'g'->>'S' FROM \"_ddb_{table_id}\" \
         WHERE item_data ? 'g'"
    )))
    .fetch_all(db)
    .await
    .expect("read the base table");
    rows.into_iter().collect()
}

/// Four writes that read "no index", then write after the GSI is ACTIVE: a new
/// item, an overwrite that changes the index key, a delete, and a create-only
/// put of a new item (`attribute_not_exists(pk)`). Paused at `at`; with
/// `conditional` the overwrite and the delete carry a condition, which puts them
/// on the transaction path whatever the pause. The create-only put writes
/// without a transaction when it is not slow, like the unconditional put.
async fn drive(at: PauseWrites, conditional: bool) {
    let s = scratch().await;
    let key_info = create_table(&s).await;
    for n in 0..10 {
        put(&s, &key_info, item(n, Some("before"), None)).await;
    }

    pause_writes_for_tests(at, Duration::from_millis(3_000));
    let ki = key_info.clone();
    let maps = ExpressionMaps::default();
    let cond = extenddb_core::expression::parse_condition(
        &extenddb_core::expression::tokenize("attribute_exists(pk)").expect("tokenize"),
    )
    .expect("parse");
    let create_only = extenddb_core::expression::parse_condition(
        &extenddb_core::expression::tokenize("attribute_not_exists(pk)").expect("tokenize"),
    )
    .expect("parse");
    let writes = async {
        let a = s
            .engine
            .put_item(&ki, item(100, Some("late"), None), false, None, &maps, None);
        let b = s.engine.put_item(
            &ki,
            item(1, Some("changed"), None),
            false,
            conditional.then_some(&cond),
            &maps,
            None,
        );
        let mut key2 = item(2, None, None);
        key2.remove("g");
        let c = s
            .engine
            .delete_item(&ki, &key2, false, conditional.then_some(&cond), &maps, None);
        let create = s.engine.put_item(
            &ki,
            item(101, Some("late create"), None),
            false,
            Some(&create_only),
            &maps,
            None,
        );
        let (a, b, c, create) = tokio::join!(a, b, c, create);
        a.expect("late put");
        b.expect("late overwrite");
        c.expect("late delete");
        create.expect("late create-only put");
    };
    let build = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        add_gsi(&s, false).await;
        pause_writes_for_tests(at, Duration::ZERO);
    };
    tokio::join!(writes, build);

    let (table_id, index_id, status) = ids(&s.db).await;
    assert_eq!(status, "ACTIVE");
    // Give the repair rows time to apply.
    for _ in 0..100 {
        if index_rows(&s.db, &index_id).await == expected_rows(&s.db, &table_id).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        index_rows(&s.db, &index_id).await,
        expected_rows(&s.db, &table_id).await,
        "the writes that missed the index were repaired ({at:?}, conditional: {conditional})"
    );
    s.cleanup().await;
}

fn with_emb(mut it: Item, a: u32) -> Item {
    it.insert(
        "emb".to_owned(),
        AttributeValue::L(vec![
            AttributeValue::N(a.to_string()),
            AttributeValue::N("1".to_owned()),
        ]),
    );
    it
}

/// `(base_pk, base_sk, vector)` for every row of the vector index.
async fn vector_rows(db: &PgPool, index_id: &str) -> BTreeSet<(String, String, String)> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT base_pk, base_sk_n::text, embedding::text FROM \"_ddb_vec_{index_id}\""
    )))
    .fetch_all(db)
    .await
    .expect("read the vector table");
    rows.into_iter().collect()
}

/// The same triple for every base item carrying `emb`.
async fn expected_vector_rows(db: &PgPool, table_id: &str) -> BTreeSet<(String, String, String)> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT pk, sk_n::text, \
                '[' || (item_data->'emb'->'L'->0->>'N') || ',' || (item_data->'emb'->'L'->1->>'N') \
                || ']' \
         FROM \"_ddb_{table_id}\" WHERE item_data ? 'emb'"
    )))
    .fetch_all(db)
    .await
    .expect("read the base table");
    rows.into_iter().collect()
}

/// [`drive`] for a vector index: the same three late writes, against an index
/// whose backfill has finished by the time they land. Returns `false` when the
/// server has no pgvector.
async fn drive_vector(at: PauseWrites, conditional: bool) -> bool {
    let s = scratch().await;
    if !s.vectors {
        s.cleanup().await;
        return false;
    }
    let key_info = create_table(&s).await;
    for n in 0..10 {
        put(&s, &key_info, with_emb(item(n, None, None), 3)).await;
    }

    // Longer than for a GSI: the vector build is detached from the request, and
    // the writes must still be paused when it publishes.
    pause_writes_for_tests(at, Duration::from_millis(6_000));
    let ki = key_info.clone();
    let maps = ExpressionMaps::default();
    let cond = extenddb_core::expression::parse_condition(
        &extenddb_core::expression::tokenize("attribute_exists(pk)").expect("tokenize"),
    )
    .expect("parse");
    let published = std::sync::atomic::AtomicBool::new(false);
    let writes = async {
        let a = s.engine.put_item(
            &ki,
            with_emb(item(100, None, None), 7),
            false,
            None,
            &maps,
            None,
        );
        let b = s.engine.put_item(
            &ki,
            with_emb(item(1, None, None), 9),
            false,
            conditional.then_some(&cond),
            &maps,
            None,
        );
        let key2 = item(2, None, None);
        let c = s
            .engine
            .delete_item(&ki, &key2, false, conditional.then_some(&cond), &maps, None);
        let (a, b, c) = tokio::join!(a, b, c);
        a.expect("late put");
        b.expect("late overwrite");
        c.expect("late delete");
        assert!(
            published.load(std::sync::atomic::Ordering::Relaxed),
            "the writes were meant to land after the index was published"
        );
    };
    let build = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let input: UpdateTableInput = serde_json::from_value(serde_json::json!({
            "TableName": TABLE,
            "VectorIndexUpdates": [{"Create": {
                "IndexName": "vidx",
                "Dimensions": 2,
                "DistanceFunction": "COSINE",
                "VectorAttribute": {"AttributeName": "emb"},
                "Projection": {"ProjectionType": "ALL"},
            }}],
        }))
        .expect("build the UpdateTable input");
        s.engine
            .update_table(ACCOUNT, input)
            .await
            .expect("add the vector index");
        for _ in 0..200 {
            let status: String = sqlx::query_scalar(
                "SELECT index_status FROM vector_indexes WHERE index_name = 'vidx'",
            )
            .fetch_one(&s.db)
            .await
            .expect("read the vector index status");
            if status == "ACTIVE" {
                published.store(true, std::sync::atomic::Ordering::Relaxed);
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    tokio::join!(writes, build);
    pause_writes_for_tests(at, Duration::ZERO);

    let (table_id, index_id): (String, String) =
        sqlx::query_as("SELECT table_id, index_id FROM vector_indexes WHERE index_name = 'vidx'")
            .fetch_one(&s.db)
            .await
            .expect("look up the vector index");
    for _ in 0..100 {
        if vector_rows(&s.db, &index_id).await == expected_vector_rows(&s.db, &table_id).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        vector_rows(&s.db, &index_id).await,
        expected_vector_rows(&s.db, &table_id).await,
        "the writes that missed the vector index were repaired ({at:?}, conditional: \
         {conditional})"
    );
    s.cleanup().await;
    true
}

#[tokio::test]
async fn writes_that_missed_a_new_gsi_are_repaired() {
    let test = "writes_that_missed_a_new_gsi_are_repaired";
    if base_conn().is_none() {
        return skip(test);
    }
    // One test for the three paths, run in sequence, because the pause is
    // process-wide.
    //
    // Unconditional writes and create-only puts on a table with no index write
    // without a transaction. Paused between that decision and the statement, they
    // stay on that path: the statement lands after the backfill, and the repair
    // runs after the statement, on its own (`fix_up_autocommit`).
    drive(PauseWrites::BeforeAutocommitStatement, false).await;
    // Paused after the catalog read instead, the same writes are already slow
    // when the decision is made and move to the transaction path, where the
    // repair commits with the write (`fix_up_stale_write`).
    drive(PauseWrites::AfterIndexRead, false).await;
    // Other conditional writes take a transaction regardless.
    drive(PauseWrites::AfterIndexRead, true).await;
    // The same three paths for a vector index, which is repaired from the item's
    // state rather than through a queued key.
    if !drive_vector(PauseWrites::BeforeAutocommitStatement, false).await {
        eprintln!("SKIP the vector cases of {test}: the PostgreSQL server has no pgvector.");
        return;
    }
    drive_vector(PauseWrites::AfterIndexRead, false).await;
    drive_vector(PauseWrites::AfterIndexRead, true).await;
}
