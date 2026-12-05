// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! The write path's index cache (`storage.postgres.write_path_index_cache_ttl_ms`).
//!
//! A cached index set comes with the stamp of the catalog read that produced it,
//! so a write served from the cache is treated as one that read the catalog that
//! long ago. These tests check the two things that follow from that: a warm cache
//! does skip the catalog read, and an index created while writers hold cached
//! "no such index" entries still ends up equal to the base table. The index is
//! created through a second engine, which shares no memory with the writers', so
//! nothing but the stamp can be what makes it work.
//!
//! Each test builds its own throwaway database, applies the shipped migrations
//! to it, and drops it when it passes. A failing test leaves its database behind
//! on purpose, named `eddb_wpic_*`, so the state that failed can be inspected.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, a base URL with no database
//! component (for example `postgresql://postgres@127.0.0.1:5432`), pointing at a
//! server whose role may create and drop databases. Without it every test here
//! reports a skip and passes. The vector test also needs pgvector on that server
//! and reports a skip without it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, BillingMode, CreateTableInput, Item, KeySchemaElement,
    KeyType, ScalarAttributeType, TableKeyInfo, UpdateTableInput,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine, TableEngine};
use extenddb_storage_postgres::{PostgresConfig, PostgresEngine, WRITE_PATH_INDEX_CACHE_MAX_TTL};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

const ACCOUNT: &str = "123456789012";
const REGION: &str = "us-east-1";
const TABLE: &str = "t_write_path_index_cache";

struct Scratch {
    /// The engine the writers use, with the cache on.
    engine: PostgresEngine,
    /// A second engine on the same databases, standing in for another server
    /// process: it shares nothing with `engine` but the database.
    other: PostgresEngine,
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
            other,
            db,
            admin,
            db_name,
            ..
        } = self;
        drop(engine);
        drop(other);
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
    let db_name = format!("eddb_wpic_{}", uuid::Uuid::new_v4().simple())[..24].to_owned();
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
    let vectors = sqlx::query("CREATE EXTENSION IF NOT EXISTS vector")
        .execute(&db)
        .await
        .is_ok();
    let open = |workers: bool| {
        let url = url.clone();
        async move {
            let engine = PostgresEngine::new(
                &PostgresConfig {
                    connection_string: url,
                    pool_size: 10,
                    max_item_size_bytes: 400_000,
                },
                REGION,
            )
            .await
            .expect("open a PostgresEngine on the scratch database");
            if workers {
                engine.start_gsi_workers()
            } else {
                engine
            }
        }
    };
    let engine = open(true).await;
    // No queue workers on the second engine. Two engines draining one queue apply
    // a vector index's rows out of order, with or without the cache; that is a
    // separate matter from what these tests are about.
    let other = open(false).await;
    assert_eq!(
        engine.set_write_path_index_cache_ttl(Some(Duration::from_secs(60))),
        Some(WRITE_PATH_INDEX_CACHE_MAX_TTL),
        "a TTL above the maximum is clamped to it"
    );
    Scratch {
        engine,
        other,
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

/// Add GSI `gidx` keyed on `g` (S) and, when `range`, `r` (N), through the other
/// engine.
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
    s.other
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

/// Assert two row sets are equal, printing only what differs: the sets run to
/// hundreds of rows.
fn assert_same_rows(
    index: &BTreeSet<(String, String, String)>,
    table: &BTreeSet<(String, String, String)>,
    what: &str,
) {
    let extra: Vec<_> = index.difference(table).take(5).collect();
    let missing: Vec<_> = table.difference(index).take(5).collect();
    assert!(
        extra.is_empty() && missing.is_empty(),
        "{what}: {} rows in the index that the table does not have (first: {extra:?}), {} rows \
         of the table missing from the index (first: {missing:?})",
        index.difference(table).count(),
        table.difference(index).count(),
    );
}

async fn set_delay(db: &PgPool, delay_ms: u32) {
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', $1) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(delay_ms.to_string())
    .execute(db)
    .await
    .expect("set the propagation delay");
}

async fn wait_queue_empty(db: &PgPool) {
    for _ in 0..1000 {
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM gsi_pending")
            .fetch_one(db)
            .await
            .expect("count pending rows");
        if n == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the propagation queue did not drain");
}

/// Items seeded before the writers start, and the share of them each of the
/// four writers walks.
const SEEDED: u32 = 8_000;
const PER_WRITER: u32 = SEEDED / 4;

/// Seed items `0..SEEDED`, each with `extra` added.
async fn seed(s: &Scratch, key_info: &TableKeyInfo, extra: &Item) {
    let mut tasks = tokio::task::JoinSet::new();
    for chunk in 0..16u32 {
        let (engine, key_info, extra) = (s.engine.clone(), key_info.clone(), extra.clone());
        tasks.spawn(async move {
            for n in (chunk..SEEDED).step_by(16) {
                let mut it = item(n, Some(&format!("g{}", n % 4)), Some(0));
                it.extend(extra.clone());
                engine
                    .put_item(&key_info, it, false, None, &ExpressionMaps::default(), None)
                    .await
                    .expect("seed");
            }
        });
    }
    while let Some(done) = tasks.join_next().await {
        done.expect("seed task");
    }
}

/// Four writers on the cached engine, until `stop`. Each walks its own quarter
/// of the seeded items once, from the highest key down, and never returns to one: a third are deleted, a
/// third overwritten, a third overwritten under a condition, every overwrite
/// with a new `r` and with `extra`.
///
/// Once only, because a second write to an item would bring the index back in
/// line whatever the first one did, and the point is to see a write the index
/// was never told about.
async fn write_until(s: &Scratch, key_info: &TableKeyInfo, stop: &AtomicBool, extra: &Item) {
    let maps = ExpressionMaps::default();
    let exists = extenddb_core::expression::parse_condition(
        &extenddb_core::expression::tokenize("attribute_exists(pk)").expect("tokenize"),
    )
    .expect("parse");
    let writer = |w: u32| {
        let (maps, exists) = (&maps, &exists);
        async move {
            let with = |mut it: Item| {
                it.extend(extra.clone());
                it
            };
            for i in 0..PER_WRITER {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                // Downwards, so that the later a write is, the earlier its item
                // comes in a backfill's key order: the writes made just after
                // the index appears are then to items its first pages cover.
                let n = (w + 1) * PER_WRITER - 1 - i;
                let r = Some(1_000_000 + n);
                let result = match i % 3 {
                    0 => s
                        .engine
                        .delete_item(key_info, &item(n, None, None), false, None, maps, None)
                        .await
                        .map(|_| ()),
                    1 => s
                        .engine
                        .put_item(
                            key_info,
                            with(item(n, Some("w"), r)),
                            false,
                            None,
                            maps,
                            None,
                        )
                        .await
                        .map(|_| ()),
                    _ => s
                        .engine
                        .put_item(
                            key_info,
                            with(item(n, Some("c"), r)),
                            false,
                            Some(exists),
                            maps,
                            None,
                        )
                        .await
                        .map(|_| ()),
                };
                result.expect("a write during the build");
            }
        }
    };
    tokio::join!(writer(0), writer(1), writer(2), writer(3));
}

/// How long the writers run before the index is created, so that each is being
/// served a cached "no index" set by then.
const BEFORE: Duration = Duration::from_millis(300);

/// How long they keep writing after the index's catalog row is committed:
/// several TTLs, so writes served from entries filled just before the commit
/// are followed by writes that know the index.
const AFTER: Duration = Duration::from_millis(1_200);

/// Set `stop` once `AFTER` has passed since the row for `index_name` appeared in
/// `catalog_table`.
async fn stop_after_publish(db: &PgPool, catalog_table: &str, index_name: &str, stop: &AtomicBool) {
    let sql = format!("SELECT count(*) FROM {catalog_table} WHERE index_name = $1");
    loop {
        let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(index_name)
            .fetch_one(db)
            .await
            .expect("look for the index row");
        if n > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(AFTER).await;
    stop.store(true, Ordering::Relaxed);
}

/// Writers on the cached engine race an UpdateTable, made through the other
/// engine, that adds `gidx`. The index must end equal to the base table.
async fn gsi_build_under_a_warm_cache(delay_ms: u32) {
    let s = scratch().await;
    let key_info = create_table(&s).await;
    seed(&s, &key_info, &Item::new()).await;
    set_delay(&s.db, delay_ms).await;

    let stop = AtomicBool::new(false);
    let extra = Item::new();
    let build = async {
        tokio::time::sleep(BEFORE).await;
        add_gsi(&s, false).await;
    };
    tokio::join!(
        write_until(&s, &key_info, &stop, &extra),
        stop_after_publish(&s.db, "indexes", "gidx", &stop),
        build
    );

    let (table_id, index_id, status) = ids(&s.db).await;
    assert_eq!(status, "ACTIVE");
    wait_queue_empty(&s.db).await;
    assert_same_rows(
        &index_rows(&s.db, &index_id).await,
        &expected_rows(&s.db, &table_id).await,
        &format!("delay {delay_ms} ms"),
    );
    s.cleanup().await;
}

#[tokio::test]
async fn a_gsi_built_by_another_engine_under_a_warm_cache_equals_the_table() {
    let test = "a_gsi_built_by_another_engine_under_a_warm_cache_equals_the_table";
    if base_conn().is_none() {
        return skip(test);
    }
    gsi_build_under_a_warm_cache(0).await;
    gsi_build_under_a_warm_cache(10).await;
}

/// `(base_pk, base_sk, vector and `r`)` for every row of the vector index. `r`
/// changes on every write, so a row left at an older state shows.
async fn vector_rows(db: &PgPool, index_id: &str) -> BTreeSet<(String, String, String)> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT base_pk, base_sk_n::text, embedding::text || ' r=' || (item_data->'r'->>'N') \
         FROM \"_ddb_vec_{index_id}\""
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
                || '] r=' || (item_data->'r'->>'N') \
         FROM \"_ddb_{table_id}\" \
         WHERE item_data ? 'emb'"
    )))
    .fetch_all(db)
    .await
    .expect("read the base table");
    rows.into_iter().collect()
}

#[tokio::test]
async fn a_vector_index_built_by_another_engine_under_a_warm_cache_equals_the_table() {
    let test = "a_vector_index_built_by_another_engine_under_a_warm_cache_equals_the_table";
    if base_conn().is_none() {
        return skip(test);
    }
    for delay_ms in [0, 10] {
        let s = scratch().await;
        if !s.vectors {
            eprintln!("SKIP {test}: the PostgreSQL server has no pgvector extension.");
            return s.cleanup().await;
        }
        let key_info = create_table(&s).await;
        let emb = |a: u32| -> Item {
            BTreeMap::from([(
                "emb".to_owned(),
                AttributeValue::L(vec![
                    AttributeValue::N(a.to_string()),
                    AttributeValue::N("1".to_owned()),
                ]),
            )])
        };
        seed(&s, &key_info, &emb(3)).await;
        set_delay(&s.db, delay_ms).await;

        let stop = AtomicBool::new(false);
        let extra = emb(7);
        let build = async {
            tokio::time::sleep(BEFORE).await;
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
            s.other
                .update_table(ACCOUNT, input)
                .await
                .expect("add the vector index");
            // The build runs detached from the request.
            for _ in 0..600 {
                let status: String = sqlx::query_scalar(
                    "SELECT index_status FROM vector_indexes WHERE index_name = 'vidx'",
                )
                .fetch_one(&s.db)
                .await
                .expect("read the vector index status");
                if status == "ACTIVE" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::join!(
            write_until(&s, &key_info, &stop, &extra),
            stop_after_publish(&s.db, "vector_indexes", "vidx", &stop),
            build
        );

        let (table_id, index_id, status): (String, String, String) = sqlx::query_as(
            "SELECT table_id, index_id, index_status FROM vector_indexes WHERE index_name = 'vidx'",
        )
        .fetch_one(&s.db)
        .await
        .expect("look up the vector index");
        assert_eq!(status, "ACTIVE");
        wait_queue_empty(&s.db).await;
        assert_same_rows(
            &vector_rows(&s.db, &index_id).await,
            &expected_vector_rows(&s.db, &table_id).await,
            &format!("delay {delay_ms} ms"),
        );
        s.cleanup().await;
    }
}

/// A warm cache serves a write without reading the catalog, and stops doing so
/// at the TTL. The catalog is changed behind both engines' backs, so that a
/// write which reads it is told apart from one which does not: the GSI key is
/// retyped to N, and a fresh read then refuses an S value for it.
#[tokio::test]
async fn a_warm_cache_skips_the_catalog_read_until_the_ttl() {
    let test = "a_warm_cache_skips_the_catalog_read_until_the_ttl";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let key_info = create_table(&s).await;
    add_gsi(&s, false).await;
    // Past any entry filled before the index existed.
    tokio::time::sleep(WRITE_PATH_INDEX_CACHE_MAX_TTL).await;
    put(&s, &key_info, item(1, Some("g"), None)).await;
    sqlx::query(
        "UPDATE tables SET attribute_definitions = \
         '[{\"AttributeName\":\"pk\",\"AttributeType\":\"S\"},\
           {\"AttributeName\":\"sk\",\"AttributeType\":\"N\"},\
           {\"AttributeName\":\"g\",\"AttributeType\":\"N\"}]'::jsonb \
         WHERE table_name = $1",
    )
    .bind(TABLE)
    .execute(&s.db)
    .await
    .expect("retype g in the catalog");
    put(&s, &key_info, item(2, Some("g"), None)).await;

    tokio::time::sleep(WRITE_PATH_INDEX_CACHE_MAX_TTL + Duration::from_millis(50)).await;
    let late = s
        .engine
        .put_item(
            &key_info,
            item(3, Some("g"), None),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await;
    assert!(
        matches!(late, Err(StorageError::Validation(_))),
        "a write after the TTL reads the catalog again: {late:?}"
    );
    s.cleanup().await;
}
