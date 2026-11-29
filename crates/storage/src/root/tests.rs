use super::*;
use crate::open;
use std::error::Error;
use std::path::Path;

#[test]
fn 여러_루트를_서로_다른_id로_추가한다() -> Result<(), Box<dyn Error>> {
    let conn = open(Path::new(":memory:"))?;

    let first_id = insert_root(&conn, "/first", [0u8; 16])?;
    let second_id = insert_root(&conn, "/second", [1u8; 16])?;

    assert_ne!(first_id, second_id);
    for (id, expected_path, expected_share_id) in [
        (first_id, "/first", [0u8; 16]),
        (second_id, "/second", [1u8; 16]),
    ] {
        let (path, share_id): (String, [u8; 16]) = conn.query_row(
            "SELECT local_path, share_id FROM roots WHERE id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(path, expected_path);
        assert_eq!(share_id, expected_share_id);
    }
    Ok(())
}

#[test]
fn 중복_루트는_기존_항목을_바꾸지_않고_거부한다() -> Result<(), Box<dyn Error>> {
    let conn = open(Path::new(":memory:"))?;
    let root_id = insert_root(&conn, "/example", [0u8; 16])?;

    let result = insert_root(&conn, "/example", [1u8; 16]);

    assert!(matches!(result, Err(StorageError::RootAlreadyExists)));
    let (count, saved_id): (i64, i64) = conn.query_row(
        "SELECT count(*), id FROM roots WHERE local_path = ?1",
        ["/example"],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!((count, saved_id), (1, root_id));
    Ok(())
}

#[test]
fn 기존_루트를_조회한다() -> Result<(), Box<dyn Error>> {
    let conn = open(Path::new(":memory:"))?;
    let root_id = insert_root(&conn, "/example", [0u8; 16])?;

    let root = get_root(&conn, root_id)?.ok_or("root not found")?;

    assert_eq!(root.id, root_id);
    assert_eq!(root.local_path, "/example");
    assert_eq!(root.share_id, [0u8; 16]);
    Ok(())
}

#[test]
fn 정확한_경로로_등록된_루트를_조회한다() -> Result<(), Box<dyn Error>> {
    let conn = open(Path::new(":memory:"))?;
    let first_id = insert_root(&conn, "/example", [0u8; 16])?;
    let second_id = insert_root(&conn, "/example-other", [1u8; 16])?;

    for (path, id) in [("/example", first_id), ("/example-other", second_id)] {
        let root = get_root_by_path(&conn, path)?.ok_or("root not found")?;
        assert_eq!((root.id, root.local_path.as_str()), (id, path));
    }
    Ok(())
}

#[test]
fn 등록되지_않은_루트_경로는_없음을_반환한다() -> Result<(), Box<dyn Error>> {
    let conn = open(Path::new(":memory:"))?;
    insert_root(&conn, "/example", [0u8; 16])?;

    assert!(get_root_by_path(&conn, "/missing")?.is_none());
    assert!(get_root_by_path(&conn, "/exam")?.is_none());
    Ok(())
}

#[test]
fn share_id로_루트_존재_여부를_확인한다() -> Result<(), Box<dyn Error>> {
    let conn = open(Path::new(":memory:"))?;
    insert_root(&conn, "/example", [7u8; 16])?;

    assert!(exists_root_by_share_id(&conn, [7u8; 16])?);
    assert!(!exists_root_by_share_id(&conn, [8u8; 16])?);
    Ok(())
}

#[test]
fn 없는_루트는_없음을_반환한다() -> Result<(), Box<dyn Error>> {
    let conn = open(Path::new(":memory:"))?;

    let root = get_root(&conn, 42)?;

    assert!(root.is_none());
    Ok(())
}

#[test]
fn 빈_데이터베이스에서는_루트가_없다() -> Result<(), Box<dyn Error>> {
    let conn = open(Path::new(":memory:"))?;

    assert!(list_roots(&conn)?.is_empty());
    Ok(())
}

#[test]
fn 등록된_루트를_나열한다() -> Result<(), Box<dyn Error>> {
    let conn = open(Path::new(":memory:"))?;
    let root_id = insert_root(&conn, "/example", [0u8; 16])?;

    let roots = list_roots(&conn)?;

    assert_eq!(roots.len(), 1);
    assert_eq!(roots[0].id, root_id);
    assert_eq!(roots[0].local_path, "/example");
    assert_eq!(roots[0].share_id, [0u8; 16]);
    Ok(())
}

#[test]
fn 등록된_모든_루트를_나열한다() -> Result<(), Box<dyn Error>> {
    let conn = open(Path::new(":memory:"))?;
    insert_root(&conn, "/a", [0u8; 16])?;
    insert_root(&conn, "/b", [1u8; 16])?;

    // 순서는 보장하지 않으므로 경로만 모아서 비교한다.
    let mut paths: Vec<String> = list_roots(&conn)?
        .into_iter()
        .map(|root| root.local_path)
        .collect();
    paths.sort();

    assert_eq!(paths, ["/a", "/b"]);
    Ok(())
}
