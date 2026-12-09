// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Put batching (`storage.postgres.put_batching`, feature `put-batching`):
//! the autocommit puts that wait together on one table are one multi-row
//! statement. These tests hold the batched puts to the answers of the
//! single-row path, and check that puts really are written together.
//!
//! Rows written by one statement have one `xmin`, so the number of distinct
//! `xmin` values in a table is the number of statements that wrote its rows.
//! Puts sent together do not all reach the batcher together: each reads the
//! table's indexes from the catalog first, a pool connection at a time. So
//! the tests bound the statements well below the puts and do not ask for one.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, a base URL with no database
//! component (for example `postgresql://postgres@127.0.0.1:5432`), pointing at a
//! server whose role may create and drop databases. Without it every test here
//! reports a skip and passes, the same convention the wire suites use.
#![cfg(feature = "put-batching")]

// The scratch database of the stream disable tests. The fixture also exports
// the stream types for those tests, and this file uses none of them.
#[allow(unused_imports)]
#[path = "common/stream_disable_fixture.rs"]
mod fixture;

use std::collections::BTreeMap;

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, BillingMode, CreateTableInput, Item, KeySchemaElement,
    KeyType, ScalarAttributeType, TableKeyInfo,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine, TableEngine};
use fixture::{ACCOUNT, Scratch, base_conn};
use sqlx::PgPool;

fn skip(test: &str) {
    eprintln!(
        "SKIP {test}: EXTENDDB_TEST_PG_CONNECTION_STRING is not set, so there is no PostgreSQL \
         to build a scratch catalog in."
    );
}

/// The scratch database of the shared fixture, with put batching on: one
/// statement in flight per table, so the puts of a wave gather behind it.
async fn scratch() -> Scratch {
    let s = fixture::scratch().await;
    Scratch {
        engine: s.engine.with_put_batching(100, 1),
        ..s
    }
}

/// A table keyed on `pk` (S) and, with `sk`, on a sort key of that type.
async fn create_table(s: &Scratch, name: &str, sk: Option<ScalarAttributeType>) -> TableKeyInfo {
    let mut key_schema = vec![KeySchemaElement {
        attribute_name: "pk".to_owned(),
        key_type: KeyType::Hash,
    }];
    let mut attribute_definitions = vec![AttributeDefinition {
        attribute_name: "pk".to_owned(),
        attribute_type: ScalarAttributeType::S,
    }];
    if let Some(attribute_type) = sk {
        key_schema.push(KeySchemaElement {
            attribute_name: "sk".to_owned(),
            key_type: KeyType::Range,
        });
        attribute_definitions.push(AttributeDefinition {
            attribute_name: "sk".to_owned(),
            attribute_type,
        });
    }
    s.engine
        .create_table(
            ACCOUNT,
            CreateTableInput {
                table_name: name.to_owned(),
                key_schema,
                attribute_definitions,
                billing_mode: Some(BillingMode::PayPerRequest),
                ..Default::default()
            },
        )
        .await
        .expect("create the table");
    s.engine
        .table_key_info(ACCOUNT, name)
        .await
        .expect("read the key info")
}

/// The four table shapes: each has its own statement.
const SHAPES: [(&str, Option<ScalarAttributeType>); 4] = [
    ("t_batch_hash", None),
    ("t_batch_s", Some(ScalarAttributeType::S)),
    ("t_batch_n", Some(ScalarAttributeType::N)),
    ("t_batch_b", Some(ScalarAttributeType::B)),
];

/// Item `n` of a table with sort key type `sk`, with `v` as its value, as a
/// put sends it. A numeric sort key is sent with a trailing zero (`7.0`),
/// which neither the key column nor a read keeps: the statement's answer for
/// that row has to be matched to the put all the same.
fn item(sk: Option<ScalarAttributeType>, n: u32, v: &str) -> Item {
    let mut it = key_as(sk, n, true);
    it.insert("v".to_owned(), AttributeValue::S(v.to_owned()));
    it
}

/// Item `n` as a read returns it.
fn read_back(sk: Option<ScalarAttributeType>, n: u32, v: &str) -> Item {
    let mut it = key(sk, n);
    it.insert("v".to_owned(), AttributeValue::S(v.to_owned()));
    it
}

fn key(sk: Option<ScalarAttributeType>, n: u32) -> Item {
    key_as(sk, n, false)
}

fn key_as(sk: Option<ScalarAttributeType>, n: u32, trailing_zero: bool) -> Item {
    let mut it = BTreeMap::new();
    match sk {
        None => {
            it.insert("pk".to_owned(), AttributeValue::S(format!("p{n}")));
        }
        Some(sk) => {
            it.insert("pk".to_owned(), AttributeValue::S(format!("p{}", n % 3)));
            let value = match sk {
                ScalarAttributeType::S => AttributeValue::S(format!("s{n}")),
                ScalarAttributeType::N if trailing_zero => AttributeValue::N(format!("{n}.0")),
                ScalarAttributeType::N => AttributeValue::N(n.to_string()),
                ScalarAttributeType::B => AttributeValue::B(n.to_be_bytes().to_vec()),
            };
            it.insert("sk".to_owned(), value);
        }
    }
    it
}

fn not_exists() -> extenddb_core::expression::Expr {
    extenddb_core::expression::parse_condition(
        &extenddb_core::expression::tokenize("attribute_not_exists(pk)").expect("tokenize"),
    )
    .expect("parse")
}

/// The number of statements that wrote the rows now in `table`.
async fn statements(db: &PgPool, table: &str) -> i64 {
    let id: String =
        sqlx::query_scalar("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2")
            .bind(ACCOUNT)
            .bind(table)
            .fetch_one(db)
            .await
            .expect("look up the table id");
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(DISTINCT xmin::text) FROM \"_ddb_{id}\""
    )))
    .fetch_one(db)
    .await
    .expect("count the writing statements")
}

async fn stored(s: &Scratch, key_info: &TableKeyInfo, key: &Item) -> Option<Item> {
    s.engine.get_item(key_info, key).await.expect("get")
}

/// Unconditional puts sent together are written by few statements, each put
/// is stored, and a second wave overwrites the first.
#[tokio::test]
async fn unconditional_puts_sent_together_share_statements() {
    let test = "unconditional_puts_sent_together_share_statements";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let maps = ExpressionMaps::default();
    for (name, sk) in SHAPES {
        let key_info = create_table(&s, name, sk).await;
        for wave in ["first", "second"] {
            let puts = (0..60u32).map(|n| {
                s.engine
                    .put_item(&key_info, item(sk, n, wave), false, None, &maps, None)
            });
            for (n, put) in futures::future::join_all(puts)
                .await
                .into_iter()
                .enumerate()
            {
                assert_eq!(
                    put.expect("put"),
                    None,
                    "{name}: put {n} of the {wave} wave"
                );
            }
            for n in 0..60u32 {
                assert_eq!(
                    stored(&s, &key_info, &key(sk, n)).await,
                    Some(read_back(sk, n, wave)),
                    "{name}: item {n} after the {wave} wave"
                );
            }
            let statements = statements(&s.db, name).await;
            assert!(
                statements <= 20,
                "{name}: 60 puts of the {wave} wave took {statements} statements"
            );
        }
    }
    s.cleanup().await;
}

/// Create-only puts sent together are written by few statements. In a second
/// wave the puts of new items succeed, and each put of an existing item fails
/// its condition with the stored item, which stays as it was.
#[tokio::test]
async fn create_only_puts_sent_together_share_statements_and_fail_one_by_one() {
    let test = "create_only_puts_sent_together_share_statements_and_fail_one_by_one";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let maps = ExpressionMaps::default();
    let cond = not_exists();
    for (name, sk) in SHAPES {
        let key_info = create_table(&s, name, sk).await;
        let wave = |range: std::ops::Range<u32>, v: &'static str| {
            let puts = range.map(|n| {
                s.engine
                    .put_item(&key_info, item(sk, n, v), true, Some(&cond), &maps, None)
            });
            futures::future::join_all(puts.collect::<Vec<_>>())
        };
        for (n, put) in wave(0..40, "first").await.into_iter().enumerate() {
            assert_eq!(put.expect("create"), None, "{name}: put {n}");
        }
        let after_first = statements(&s.db, name).await;
        assert!(
            after_first <= 15,
            "{name}: 40 creates took {after_first} statements"
        );
        // Items 20..40 exist, items 40..60 do not.
        for (i, put) in wave(20..60, "second").await.into_iter().enumerate() {
            let n = 20 + u32::try_from(i).expect("small");
            if n < 40 {
                match put {
                    Err(StorageError::ConditionFailed(Some(old))) => {
                        assert_eq!(old, read_back(sk, n, "first"), "{name}: put {n}");
                    }
                    other => panic!("{name}: put {n}: expected ConditionFailed, got {other:?}"),
                }
            } else {
                assert_eq!(put.expect("create"), None, "{name}: put {n}");
            }
        }
        for n in 0..60u32 {
            let v = if n < 40 { "first" } else { "second" };
            assert_eq!(
                stored(&s, &key_info, &key(sk, n)).await,
                Some(read_back(sk, n, v)),
                "{name}: item {n}"
            );
        }
        let after_second = statements(&s.db, name).await;
        assert!(
            after_second <= after_first + 10,
            "{name}: 20 more creates took {} statements",
            after_second - after_first
        );
    }
    s.cleanup().await;
}

/// Create-only puts of one item sent together have one winner, and each of
/// the others fails with the winner's item.
#[tokio::test]
async fn create_only_puts_of_one_item_have_one_winner() {
    let test = "create_only_puts_of_one_item_have_one_winner";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let maps = ExpressionMaps::default();
    let cond = not_exists();
    let sk = Some(ScalarAttributeType::N);
    let key_info = create_table(&s, "t_batch_race", sk).await;
    for round in 0..20u32 {
        let writers: Vec<String> = (0..8).map(|w| format!("w{w}")).collect();
        let attempts = writers.iter().map(|w| {
            s.engine.put_item(
                &key_info,
                item(sk, round, w),
                false,
                Some(&cond),
                &maps,
                None,
            )
        });
        let results = futures::future::join_all(attempts).await;
        assert_eq!(
            results.iter().filter(|r| r.is_ok()).count(),
            1,
            "round {round}: {results:?}"
        );
        let winner = stored(&s, &key_info, &key(sk, round))
            .await
            .expect("the winner's item");
        for r in &results {
            match r {
                Ok(_) => {}
                Err(StorageError::ConditionFailed(Some(old))) => assert_eq!(old, &winner),
                Err(e) => panic!("round {round}: {e:?}"),
            }
        }
    }
    s.cleanup().await;
}

/// Unconditional puts of one item sent together all succeed, which they
/// could not in one statement (`ON CONFLICT DO UPDATE` refuses to touch a row
/// twice), and one of them is stored. Which one is not fixed here: the puts
/// reach the batcher in the order their catalog reads finish.
#[tokio::test]
async fn unconditional_puts_of_one_item_all_succeed() {
    let test = "unconditional_puts_of_one_item_all_succeed";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let maps = ExpressionMaps::default();
    let key_info = create_table(&s, "t_batch_same", None).await;
    for round in 0..20u32 {
        let values: Vec<String> = (0..6).map(|w| format!("r{round}w{w}")).collect();
        let puts = values.iter().map(|v| {
            s.engine
                .put_item(&key_info, item(None, 1, v), false, None, &maps, None)
        });
        for put in futures::future::join_all(puts).await {
            assert_eq!(put.expect("put"), None);
        }
        let stored = stored(&s, &key_info, &key(None, 1)).await;
        assert!(
            values.iter().any(|v| stored == Some(read_back(None, 1, v))),
            "round {round}: {stored:?}"
        );
    }
    s.cleanup().await;
}

/// A statement that fails writes none of its puts, and each is then written
/// on the single-row path: here the data table is gone, and each put reports
/// the error the single-row statement reports for that.
#[tokio::test]
async fn puts_of_a_failed_statement_are_answered_one_by_one() {
    let test = "puts_of_a_failed_statement_are_answered_one_by_one";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let maps = ExpressionMaps::default();
    let key_info = create_table(&s, "t_batch_gone", None).await;
    let id: String = sqlx::query_scalar("SELECT table_id FROM tables WHERE table_name = $1")
        .bind("t_batch_gone")
        .fetch_one(&s.db)
        .await
        .expect("look up the table id");
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE \"_ddb_{id}\"")))
        .execute(&s.db)
        .await
        .expect("drop the data table");
    let puts = (0..10u32).map(|n| {
        s.engine
            .put_item(&key_info, item(None, n, "v"), false, None, &maps, None)
    });
    for put in futures::future::join_all(puts).await {
        assert!(
            matches!(put, Err(StorageError::TableNotFound(_))),
            "expected TableNotFound, got {put:?}"
        );
    }
    s.cleanup().await;
}
