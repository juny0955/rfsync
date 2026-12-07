use std::path::Path;

use rfsync_protocol::{Entry, VersionVector};
use rfsync_storage::DbConnection;

use crate::{error::EngineError, local::db::hash_from_hex};

/// last_seq = 읽은 행 중 가장 큰 seq
/// 읽은 행이없으면 받은 값 그대로
pub(crate) struct IndexRead {
    pub entries: Vec<Entry>,
    pub last_seq: i64,
}

pub fn build_index(
    conn: &DbConnection,
    root_id: i64,
    mut last_seq: i64,
) -> Result<IndexRead, EngineError> {
    let files = rfsync_storage::get_files_after_seq(conn, root_id, last_seq)?;

    let mut entries = Vec::new();
    for (path, file) in files {
        let path = if path.is_empty() {
            file.name.clone()
        } else {
            format!("{path}/{}", file.name)
        };

        entries.push(Entry {
            size: u64::try_from(file.size)?,
            hash: hash_from_hex(&file.hash)?,
            modified_secs: file.modified_secs,
            modified_nanos: file.modified_nanos,
            deleted: file.deleted,
            version: VersionVector::from_bytes(&file.version)?,
            path,
        });

        if last_seq < file.seq {
            last_seq = file.seq
        }
    }

    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(IndexRead { entries, last_seq })
}

/// 루트의 파일 목록을 만든다. 루트가 없으면 빈 목록이다.
///
/// 반환 (last_seq, Vec<Entry>)
pub(crate) fn load_index(
    db_path: &Path,
    root_id: i64,
    last_seq: i64,
) -> Result<IndexRead, EngineError> {
    let conn = rfsync_storage::open(db_path)?;
    let root =
        rfsync_storage::get_root(&conn, root_id)?.ok_or(EngineError::RootNotFound(root_id))?;

    build_index(&conn, root.id, last_seq)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 스캔 대상 폴더와 DB를 서로 다른 임시 폴더에 두고 루트를 등록한다.
    /// DB가 스캔 대상 안에 있으면 DB 파일이 목록에 끼어들기 때문이다.
    fn register(
        files: &[(&str, &str)],
    ) -> (tempfile::TempDir, tempfile::TempDir, DbConnection, i64) {
        let root_dir = tempfile::tempdir().unwrap();
        let db_dir = tempfile::tempdir().unwrap();

        for (path, content) in files {
            let full = root_dir.path().join(path);
            std::fs::create_dir_all(full.parent().unwrap()).unwrap();
            std::fs::write(full, content).unwrap();
        }

        let db = db_dir.path().join("test.db");
        let root_id =
            crate::register_root(root_dir.path(), &db, crate::DeviceId::from_cert(b"test"))
                .unwrap();
        let conn = rfsync_storage::open(&db).unwrap();

        (root_dir, db_dir, conn, root_id)
    }

    #[test]
    fn 저장된_파일이_경로와_크기와_해시를_가진_entry가_된다() {
        let (_root, _db, conn, root_id) = register(&[("a.txt", "hello"), ("sub/b.txt", "world!")]);

        let index = build_index(&conn, root_id, 0).unwrap();

        assert_eq!(index.entries.len(), 2);
        assert_eq!(index.entries[0].path, "a.txt");
        assert_eq!(index.entries[0].size, 5);
        assert_eq!(index.entries[0].hash, *blake3::hash(b"hello").as_bytes());
        assert_eq!(index.entries[1].path, "sub/b.txt");
        assert_eq!(index.entries[1].size, 6);
        assert_eq!(index.entries[1].hash, *blake3::hash(b"world!").as_bytes());
    }

    #[test]
    fn 삭제_표시된_파일은_deleted_entry가_된다() {
        let (_root, _db, conn, root_id) = register(&[("keep.txt", "1"), ("gone.txt", "2")]);
        let gone = rfsync_storage::get_files_by_root_id(&conn, root_id)
            .unwrap()
            .into_iter()
            .find(|file| file.name == "gone.txt")
            .unwrap();
        rfsync_storage::mark_file_deleted(&conn, gone.id, &gone.version).unwrap();

        let index = build_index(&conn, root_id, 0).unwrap();

        let flags: Vec<(&str, bool)> = index
            .entries
            .iter()
            .map(|entry| (entry.path.as_str(), entry.deleted))
            .collect();
        assert_eq!(flags, [("gone.txt", true), ("keep.txt", false)]);
        // 삭제 기록에도 지우기 직전 내용의 해시가 남아 있다.
        assert_eq!(index.entries[0].hash, *blake3::hash(b"2").as_bytes());
    }

    #[test]
    fn 저장된_버전이_entry의_version이_된다() {
        let (_root, _db, conn, root_id) = register(&[("a.txt", "1"), ("b.txt", "2")]);
        let mut stored = VersionVector::default();
        stored.bump(rfsync_protocol::DeviceId::from_cert(b"device"));
        stored.bump(rfsync_protocol::DeviceId::from_cert(b"device"));
        let mut file = rfsync_storage::get_files_by_root_id(&conn, root_id)
            .unwrap()
            .into_iter()
            .find(|file| file.name == "a.txt")
            .unwrap();
        file.version = stored.to_bytes().unwrap();
        rfsync_storage::update_file(&conn, &file).unwrap();

        let index = build_index(&conn, root_id, 0).unwrap();

        assert_eq!(index.entries[0].path, "a.txt");
        assert_eq!(index.entries[0].version, stored);
        // 버전을 바꾸지 않은 파일은 처음 등록 때의 `{나: 1}` 그대로다.
        let mut registered = VersionVector::default();
        registered.bump(crate::DeviceId::from_cert(b"test"));
        assert_eq!(index.entries[1].version, registered);
    }

    #[test]
    fn 읽을_수_없는_버전이_저장되어_있으면_에러다() {
        let (_root, _db, conn, root_id) = register(&[("a.txt", "1")]);
        let mut file = rfsync_storage::get_files_by_root_id(&conn, root_id)
            .unwrap()
            .remove(0);
        file.version = Vec::new();
        rfsync_storage::update_file(&conn, &file).unwrap();

        assert!(build_index(&conn, root_id, 0).is_err());
    }

    #[test]
    fn 깊은_폴더의_파일도_슬래시로_이어진_경로가_된다() {
        let (_root, _db, conn, root_id) = register(&[("x/y/z.txt", "deep")]);

        let index = build_index(&conn, root_id, 0).unwrap();

        assert_eq!(index.entries.len(), 1);
        assert_eq!(index.entries[0].path, "x/y/z.txt");
    }

    #[test]
    fn entry는_경로순으로_정렬된다() {
        let (_root, _db, conn, root_id) = register(&[
            ("c.txt", "3"),
            ("a.txt", "1"),
            ("b/d.txt", "4"),
            ("b.txt", "2"),
        ]);

        let paths: Vec<String> = build_index(&conn, root_id, 0)
            .unwrap()
            .entries
            .into_iter()
            .map(|entry| entry.path)
            .collect();

        let mut sorted = paths.clone();
        sorted.sort();
        assert_eq!(paths, sorted);
        assert_eq!(paths.len(), 4);
    }

    #[test]
    fn 파일이_없는_루트는_빈_index가_된다() {
        let (_root, _db, conn, root_id) = register(&[]);

        let index = build_index(&conn, root_id, 0).unwrap();

        assert_eq!(index.entries, Vec::new());
        assert_eq!(index.last_seq, 0);
    }

    #[test]
    fn 빈_폴더만_있는_루트도_빈_index가_된다() {
        let root_dir = tempfile::tempdir().unwrap();
        let db_dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(root_dir.path().join("empty")).unwrap();
        let db = db_dir.path().join("test.db");
        let root_id =
            crate::register_root(root_dir.path(), &db, crate::DeviceId::from_cert(b"test"))
                .unwrap();
        let conn = rfsync_storage::open(&db).unwrap();

        let index = build_index(&conn, root_id, 0).unwrap();

        assert_eq!(index.entries, Vec::new());
        assert_eq!(index.last_seq, 0);
    }

    #[test]
    fn 루트가_없으면_root_not_found() {
        let db_dir = tempfile::tempdir().unwrap();
        let db = db_dir.path().join("test.db");
        rfsync_storage::open(&db).unwrap();

        let result = load_index(&db, 1, 0);

        assert!(matches!(result, Err(EngineError::RootNotFound(1))));
    }

    #[test]
    fn 등록된_루트의_파일_목록을_돌려준다() {
        let root_dir = tempfile::tempdir().unwrap();
        let db_dir = tempfile::tempdir().unwrap();
        std::fs::write(root_dir.path().join("a.txt"), "hello").unwrap();
        std::fs::create_dir(root_dir.path().join("sub")).unwrap();
        std::fs::write(root_dir.path().join("sub/b.txt"), "world").unwrap();
        let db = db_dir.path().join("test.db");
        let root_id =
            crate::register_root(root_dir.path(), &db, crate::DeviceId::from_cert(b"test"))
                .unwrap();

        let loaded = load_index(&db, root_id, 0).unwrap();

        let conn = rfsync_storage::open(&db).unwrap();

        let index = build_index(&conn, root_id, 0).unwrap();

        assert_eq!(index.entries, loaded.entries);
        assert_eq!(index.last_seq, loaded.last_seq);
        let paths: Vec<&str> = loaded
            .entries
            .iter()
            .map(|entry| entry.path.as_str())
            .collect();
        assert_eq!(paths, ["a.txt", "sub/b.txt"]);
    }

    #[test]
    fn 전체를_읽으면_책갈피는_읽은_행의_가장_큰_순번이다() {
        let (_root, _db, conn, root_id) = register(&[("a.txt", "1"), ("b.txt", "2")]);
        let mut file = rfsync_storage::get_files_by_root_id(&conn, root_id)
            .unwrap()
            .remove(0);
        file.size = 9;
        rfsync_storage::update_file(&conn, &file).unwrap(); // 등록 때 1, 2를 받았고 이 갱신이 3

        let index = build_index(&conn, root_id, 0).unwrap();

        assert_eq!(index.last_seq, 3);
        assert_eq!(index.entries.len(), 2);
    }

    #[test]
    fn 책갈피_뒤에_바뀐_파일만_읽고_없으면_책갈피를_그대로_돌려준다() {
        let (_root, _db, conn, root_id) = register(&[("a.txt", "1"), ("b.txt", "2")]);
        let index = build_index(&conn, root_id, 0).unwrap();

        assert_eq!(index.entries.len(), 2);
        assert_eq!(index.last_seq, 2);

        let mut file = rfsync_storage::get_files_by_root_id(&conn, root_id)
            .unwrap()
            .into_iter()
            .find(|file| file.name == "b.txt")
            .unwrap();
        file.size = 9;
        rfsync_storage::update_file(&conn, &file).unwrap();

        let changed = build_index(&conn, root_id, index.last_seq).unwrap();
        let paths: Vec<&str> = changed
            .entries
            .iter()
            .map(|entry| entry.path.as_str())
            .collect();
        assert_eq!(paths, ["b.txt"]);
        assert_eq!(changed.entries[0].size, 9);
        assert_eq!(changed.last_seq, index.last_seq + 1);
    }
}
