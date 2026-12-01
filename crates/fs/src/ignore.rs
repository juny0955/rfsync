//! 동기화에서 빼는 이름: rfsync가 받는 동안 만드는 임시 파일과 OS가 만드는 파일.

use std::ffi::OsStr;

/// 받는 도중의 파일 이름 앞에 붙이는 말. 끝나면 이름이 바뀌거나 지워진다.
pub const TEMP_PREFIX: &str = ".rfsync-tmp-";

/// 이름이 정확히 같으면 뺀다.
const IGNORED_NAMES: &[&str] = &[
    // macOS
    ".DS_Store",
    ".Spotlight-V100",
    ".Trashes",
    ".fseventsd",
    ".TemporaryItems",
    "Icon\r",
    // Windows
    "Thumbs.db",
    "desktop.ini",
    "$RECYCLE.BIN",
    "System Volume Information",
];

/// 이 이름으로 시작하면 뺀다.
const IGNORED_PREFIXES: &[&str] = &[TEMP_PREFIX, "._"];

/// 경로의 한 부분(폴더 이름이나 파일 이름)이 동기화에서 빠지는지.
pub fn is_ignored(name: &OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    IGNORED_NAMES.contains(&name) || IGNORED_PREFIXES.iter().any(|p| name.starts_with(p))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 임시_파일과_os_파일은_무시한다() {
        for name in [
            ".rfsync-tmp-abc",
            ".DS_Store",
            "._note.txt",
            "Icon\r",
            "Thumbs.db",
            "$RECYCLE.BIN",
        ] {
            assert!(is_ignored(OsStr::new(name)), "{name:?}");
        }
    }

    #[test]
    fn 일반_파일과_충돌_보존_파일은_무시하지_않는다() {
        for name in [
            "note.txt",
            ".bashrc",
            "Icon",
            "thumbs.db.bak",
            "note.sync-conflict-20261201-000000-abcd.txt",
        ] {
            assert!(!is_ignored(OsStr::new(name)), "{name:?}");
        }
    }
}
