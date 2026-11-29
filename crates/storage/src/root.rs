use rusqlite::{Connection, OptionalExtension, params};

use crate::error::StorageError;

#[derive(Debug)]
pub struct Root {
    pub id: i64,
    pub local_path: String,
    pub share_id: [u8; 16],
}

// 임시: 루트가 하나뿐이라고 가정해 정렬을 보장하지 않는다. 공유 모델(share_id)을 넣을 때 다시 설계한다.
pub fn list_roots(conn: &Connection) -> Result<Vec<Root>, StorageError> {
    let mut stmt = conn.prepare(&format!("SELECT {ROOT_COLUMNS} FROM roots"))?;

    let rows = stmt.query_map([], row_to_root)?;

    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

pub fn insert_root(
    conn: &Connection,
    local_path: &str,
    share_id: [u8; 16],
) -> Result<i64, StorageError> {
    conn.query_row(
        "INSERT INTO roots (local_path, share_id)
         VALUES (?1, ?2)
         ON CONFLICT(local_path) DO NOTHING RETURNING id",
        params![local_path, share_id],
        |row| row.get(0),
    )
    .optional()?
    .ok_or(StorageError::RootAlreadyExists)
}

pub fn get_root(conn: &Connection, root_id: i64) -> Result<Option<Root>, StorageError> {
    let root = conn
        .query_row(
            &format!("SELECT {ROOT_COLUMNS} FROM roots WHERE id = ?1"),
            [root_id],
            row_to_root,
        )
        .optional()?;

    Ok(root)
}

pub fn get_root_by_path(conn: &Connection, local_path: &str) -> Result<Option<Root>, StorageError> {
    let root = conn
        .query_row(
            &format!("SELECT {ROOT_COLUMNS} FROM roots WHERE local_path = ?1"),
            [local_path],
            row_to_root,
        )
        .optional()?;

    Ok(root)
}

pub fn exists_root_by_share_id(
    conn: &Connection,
    share_id: [u8; 16],
) -> Result<bool, StorageError> {
    let exists = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM roots WHERE share_id = ?1)",
        params![share_id],
        |row| row.get::<_, bool>(0),
    )?;

    Ok(exists)
}

// SELECT 컬럼 목록. row_to_root의 인덱스 순서와 맞아야 한다.
const ROOT_COLUMNS: &str = "id, local_path, share_id";

fn row_to_root(row: &rusqlite::Row<'_>) -> rusqlite::Result<Root> {
    Ok(Root {
        id: row.get(0)?,
        local_path: row.get(1)?,
        share_id: row.get(2)?,
    })
}

#[cfg(test)]
mod tests;
