// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Multi-row puts (`storage.postgres.put_batching`, feature `put-batching`).
//!
//! The two autocommit puts of `put_item` (an unconditional put and a
//! create-only put, on a table with no index and no stream to maintain) are
//! each one single-row statement. With put batching on, the puts that are
//! waiting at the same moment on one table, from one request or from many,
//! are written as one multi-row statement of the same kind
//! (`extenddb_put_batcher` gathers them).
//!
//! A batch only ever does what its puts would have done one at a time:
//!
//! - No two puts of a batch name one item, so no put of a batch can see
//!   another. Two puts to one item go in separate batches. With one statement
//!   in flight per table (`put_batch_flushers = 1`) they are applied in the
//!   order they arrived. With more, two batches may run at once, and the two
//!   puts in either order, as two single-row puts in flight together may.
//! - A batch is one statement and one commit. A create-only put whose item
//!   exists inserts no row, as on its own, and the other rows are not
//!   affected by it.
//! - A put the batch did not write falls back to the single-row path, which
//!   answers it: a create-only put that inserted no row (the path reads the
//!   item for the failed condition and retries a lost create race), and every
//!   put of a batch whose statement failed.
//!
//! The rows of a statement are in key order, so two batches that overlap
//! take their row locks in one order and cannot deadlock each other.

use std::collections::HashSet;
use std::sync::Arc;

use extenddb_put_batcher::Batcher;
use extenddb_storage::util::SortKeyValue;
use sqlx::PgPool;
use sqlx::types::BigDecimal;

use super::index::sqlstate_message;

/// Which of the two autocommit puts a batch is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum PutKind {
    /// `ON CONFLICT DO UPDATE`: the put overwrites.
    Upsert,
    /// `ON CONFLICT DO NOTHING`: the put writes only an item that is absent.
    CreateOnly,
}

/// One statement shape on one table.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Group {
    ddb_table: String,
    sk_col: Option<&'static str>,
    kind: PutKind,
}

/// One put waiting for its batch.
pub(crate) struct Row {
    /// The item's identity within its table (see [`identity`]).
    identity: String,
    pk: String,
    sk: Option<SortKeyValue>,
    item_json: serde_json::Value,
}

/// What a batch did with a put.
pub(crate) enum Outcome {
    Written,
    /// The batch did not write the put, which is handed back for the
    /// single-row path.
    NotWritten(serde_json::Value),
}

pub(crate) struct PutBatcher {
    batcher: Batcher<Group, String, Row, Outcome>,
}

impl std::fmt::Debug for PutBatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PutBatcher").finish_non_exhaustive()
    }
}

impl PutBatcher {
    /// A batcher that writes to `data_pool`, at most `max_rows` puts to a
    /// statement and at most `max_flushers` statements in flight per table
    /// and kind.
    pub(crate) fn new(data_pool: PgPool, max_rows: usize, max_flushers: usize) -> Arc<Self> {
        let batcher = Batcher::new(max_rows, max_flushers, move |group: Group, rows| {
            let pool = data_pool.clone();
            Box::pin(async move { flush(&pool, &group, rows).await })
        });
        Arc::new(Self { batcher })
    }

    /// Write one put with its batch. `None` when the batch wrote it. Otherwise
    /// the item to write on the single-row path, or `Err` when the batcher
    /// lost the put's outcome (the single-row path is safe then too: both
    /// kinds of put may be repeated).
    pub(crate) async fn put(
        &self,
        kind: PutKind,
        ddb_table: &str,
        pk: &str,
        sk: Option<(&'static str, &SortKeyValue)>,
        item_json: serde_json::Value,
    ) -> Result<Option<serde_json::Value>, Lost> {
        let group = Group {
            ddb_table: ddb_table.to_owned(),
            sk_col: sk.map(|(sk_col, _)| sk_col),
            kind,
        };
        let sk = sk.map(|(_, sk)| sk);
        let identity = identity(pk, sk);
        let row = Row {
            identity: identity.clone(),
            pk: pk.to_owned(),
            sk: sk.map(copy_sort_key),
            item_json,
        };
        match self.batcher.submit(group, identity, row).await {
            Some(Outcome::Written) => Ok(None),
            Some(Outcome::NotWritten(item_json)) => Ok(Some(item_json)),
            None => Err(Lost),
        }
    }
}

/// A copy of a sort key value, which the storage crate's type does not derive.
fn copy_sort_key(sk: &SortKeyValue) -> SortKeyValue {
    match sk {
        SortKeyValue::S(s) => SortKeyValue::S(s.clone()),
        SortKeyValue::N(n) => SortKeyValue::N(n.clone()),
        SortKeyValue::B(b) => SortKeyValue::B(b.clone()),
    }
}

/// The batcher lost a put's outcome.
pub(crate) struct Lost;

/// An item's identity within its table: its partition key text and its sort
/// key. Two sort keys that are one number have one identity (`1` and `1.0`),
/// as they have one row.
fn identity(pk: &str, sk: Option<&SortKeyValue>) -> String {
    use std::fmt::Write as _;
    // The partition key column is TEXT, which holds no NUL.
    let mut id = String::with_capacity(pk.len() + 24);
    id.push_str(pk);
    id.push('\0');
    match sk {
        None => {}
        Some(SortKeyValue::S(s)) => {
            id.push('s');
            id.push_str(s);
        }
        Some(SortKeyValue::N(n)) => {
            let _ = write!(id, "n{}", n.normalized());
        }
        Some(SortKeyValue::B(b)) => {
            id.push('b');
            for byte in b {
                let _ = write!(id, "{byte:02x}");
            }
        }
    }
    id
}

/// The sort key values of a statement, one array for the column's type.
enum SortKeys {
    S(Vec<String>),
    N(Vec<BigDecimal>),
    B(Vec<Vec<u8>>),
}

/// Write `rows` as one statement and answer each, in the order given.
async fn flush(pool: &PgPool, group: &Group, mut rows: Vec<Row>) -> Vec<Outcome> {
    // Key order within the statement (see the module comment).
    let mut order: Vec<usize> = (0..rows.len()).collect();
    order.sort_unstable_by(|&a, &b| rows[a].identity.cmp(&rows[b].identity));

    let mut pks: Vec<String> = Vec::with_capacity(rows.len());
    let mut items: Vec<serde_json::Value> = Vec::with_capacity(rows.len());
    for &i in &order {
        pks.push(std::mem::take(&mut rows[i].pk));
        items.push(std::mem::take(&mut rows[i].item_json));
    }
    let sort_keys = sort_keys(&rows, &order);

    let written = match sort_keys {
        Ok(sort_keys) => execute(pool, group, &pks, sort_keys.as_ref(), &items).await,
        Err(message) => Err(message),
    };

    // Hand each item back to its row, for the puts the statement did not write.
    for (&i, item) in order.iter().zip(items) {
        rows[i].item_json = item;
    }
    match written {
        Ok(None) => rows.iter().map(|_| Outcome::Written).collect(),
        Ok(Some(inserted)) => rows
            .into_iter()
            .map(|row| {
                if inserted.contains(&row.identity) {
                    Outcome::Written
                } else {
                    Outcome::NotWritten(row.item_json)
                }
            })
            .collect(),
        Err(message) => {
            // Every put is answered by the single-row path, which reports its
            // own error if it fails too.
            tracing::debug!(
                table = %group.ddb_table,
                rows = rows.len(),
                error = %message,
                "a multi-row put failed; its puts are written one at a time"
            );
            rows.into_iter()
                .map(|row| Outcome::NotWritten(row.item_json))
                .collect()
        }
    }
}

/// The sort keys of `rows` in `order`, or `None` on a table without one.
fn sort_keys(rows: &[Row], order: &[usize]) -> Result<Option<SortKeys>, String> {
    let Some(first) = order.first().and_then(|&i| rows[i].sk.as_ref()) else {
        return Ok(None);
    };
    let mismatch = || "sort keys of two types in one batch".to_owned();
    let mut keys = match first {
        SortKeyValue::S(_) => SortKeys::S(Vec::with_capacity(order.len())),
        SortKeyValue::N(_) => SortKeys::N(Vec::with_capacity(order.len())),
        SortKeyValue::B(_) => SortKeys::B(Vec::with_capacity(order.len())),
    };
    for &i in order {
        match (&mut keys, rows[i].sk.as_ref()) {
            (SortKeys::S(v), Some(SortKeyValue::S(s))) => v.push(s.clone()),
            (SortKeys::N(v), Some(SortKeyValue::N(n))) => v.push(n.clone()),
            (SortKeys::B(v), Some(SortKeyValue::B(b))) => v.push(b.clone()),
            _ => return Err(mismatch()),
        }
    }
    Ok(Some(keys))
}

/// Run the statement. For an upsert, `None`: every row is written. For a
/// create-only put, the identities of the rows inserted.
async fn execute(
    pool: &PgPool,
    group: &Group,
    pks: &[String],
    sort_keys: Option<&SortKeys>,
    items: &[serde_json::Value],
) -> Result<Option<HashSet<String>>, String> {
    let sql = statement(group, sort_keys);
    let sql = sqlx::AssertSqlSafe(sql);
    let err = |e: sqlx::Error| sqlstate_message(&e);
    if group.kind == PutKind::Upsert {
        let query = sqlx::query(sql).bind(pks);
        let query = match sort_keys {
            None => query,
            Some(SortKeys::S(v)) => query.bind(v),
            Some(SortKeys::N(v)) => query.bind(v),
            Some(SortKeys::B(v)) => query.bind(v),
        };
        query.bind(items).execute(pool).await.map_err(err)?;
        return Ok(None);
    }
    let inserted: HashSet<String> = match sort_keys {
        None => sqlx::query_as::<_, (String,)>(sql)
            .bind(pks)
            .bind(items)
            .fetch_all(pool)
            .await
            .map_err(err)?
            .into_iter()
            .map(|(pk,)| identity(&pk, None))
            .collect(),
        Some(SortKeys::S(v)) => sqlx::query_as::<_, (String, String)>(sql)
            .bind(pks)
            .bind(v)
            .bind(items)
            .fetch_all(pool)
            .await
            .map_err(err)?
            .into_iter()
            .map(|(pk, sk)| identity(&pk, Some(&SortKeyValue::S(sk))))
            .collect(),
        Some(SortKeys::N(v)) => sqlx::query_as::<_, (String, BigDecimal)>(sql)
            .bind(pks)
            .bind(v)
            .bind(items)
            .fetch_all(pool)
            .await
            .map_err(err)?
            .into_iter()
            .map(|(pk, sk)| identity(&pk, Some(&SortKeyValue::N(sk))))
            .collect(),
        Some(SortKeys::B(v)) => sqlx::query_as::<_, (String, Vec<u8>)>(sql)
            .bind(pks)
            .bind(v)
            .bind(items)
            .fetch_all(pool)
            .await
            .map_err(err)?
            .into_iter()
            .map(|(pk, sk)| identity(&pk, Some(&SortKeyValue::B(sk))))
            .collect(),
    };
    Ok(Some(inserted))
}

/// The multi-row statement of `group`: the single-row statement of its kind,
/// with its rows taken from one array per column. Its text does not depend on
/// the number of rows, so the server prepares it once.
fn statement(group: &Group, sort_keys: Option<&SortKeys>) -> String {
    let table = &group.ddb_table;
    let (columns, arrays, conflict) = match (group.sk_col, sort_keys) {
        (Some(sk_col), Some(keys)) => {
            let sk_type = match keys {
                SortKeys::S(_) => "text",
                SortKeys::N(_) => "numeric",
                SortKeys::B(_) => "bytea",
            };
            (
                format!("pk, {sk_col}, item_data"),
                format!("$1::text[], $2::{sk_type}[], $3::jsonb[]"),
                format!("pk, {sk_col}"),
            )
        }
        _ => (
            "pk, item_data".to_owned(),
            "$1::text[], $2::jsonb[]".to_owned(),
            "pk".to_owned(),
        ),
    };
    let action = match group.kind {
        PutKind::Upsert => "DO UPDATE SET item_data = EXCLUDED.item_data".to_owned(),
        PutKind::CreateOnly => format!("DO NOTHING RETURNING {conflict}"),
    };
    format!(
        "INSERT INTO {table} ({columns}) SELECT * FROM UNNEST({arrays}) \
         ON CONFLICT ({conflict}) {action}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group(sk_col: Option<&'static str>, kind: PutKind) -> Group {
        Group {
            ddb_table: "\"_ddb_t\"".to_owned(),
            sk_col,
            kind,
        }
    }

    #[test]
    fn statements() {
        assert_eq!(
            statement(&group(None, PutKind::Upsert), None),
            "INSERT INTO \"_ddb_t\" (pk, item_data) SELECT * FROM UNNEST($1::text[], \
             $2::jsonb[]) ON CONFLICT (pk) DO UPDATE SET item_data = EXCLUDED.item_data"
        );
        assert_eq!(
            statement(
                &group(Some("sk_b"), PutKind::CreateOnly),
                Some(&SortKeys::B(Vec::new()))
            ),
            "INSERT INTO \"_ddb_t\" (pk, sk_b, item_data) SELECT * FROM UNNEST($1::text[], \
             $2::bytea[], $3::jsonb[]) ON CONFLICT (pk, sk_b) DO NOTHING RETURNING pk, sk_b"
        );
    }

    #[test]
    fn one_number_has_one_identity() {
        let n = |s: &str| SortKeyValue::N(s.parse().unwrap());
        assert_eq!(
            identity("p", Some(&n("1"))),
            identity("p", Some(&n("1.00")))
        );
        assert_eq!(
            identity("p", Some(&n("100"))),
            identity("p", Some(&n("1E+2")))
        );
        assert_ne!(identity("p", Some(&n("1"))), identity("p", Some(&n("10"))));
        // A string sort key is not confused with a number or with bytes.
        assert_ne!(
            identity("p", Some(&SortKeyValue::S("1".to_owned()))),
            identity("p", Some(&n("1")))
        );
        assert_ne!(
            identity("pa", None),
            identity("p", Some(&SortKeyValue::S("a".to_owned())))
        );
    }
}
