CREATE TABLE devices (
    id              INTEGER PRIMARY KEY,
    cert_der        BLOB NOT NULL UNIQUE,
    name            TEXT,
    endpoint        TEXT,
    paired_at       INTEGER NOT NULL
) STRICT;

CREATE TABLE roots (
    id              INTEGER PRIMARY KEY,
    local_path      TEXT NOT NULL UNIQUE,
    share_id        BLOB NOT NULL UNIQUE
                    CHECK ( length(share_id) = 16 ),

    has_snapshot    INTEGER NOT NULL DEFAULT 0
                    CHECK (has_snapshot IN (0, 1) )
) STRICT;

CREATE TABLE folders (
    id              INTEGER PRIMARY KEY,
    root_id         INTEGER NOT NULL
                    REFERENCES roots(id) ON DELETE CASCADE,
    relative_path   TEXT NOT NULL,

    UNIQUE (root_id, relative_path)
) STRICT;

CREATE TABLE files (
    id              INTEGER PRIMARY KEY,
    folder_id       INTEGER NOT NULL
                    REFERENCES folders(id) ON DELETE CASCADE,
    name            TEXT NOT NULL CHECK ( name <> '' ),
    fsize           INTEGER NOT NULL CHECK ( fsize >= 0 ),
    hash            TEXT NOT NULL CHECK ( length(hash) = 64 ),
    modified_secs   INTEGER NOT NULL,
    modified_nanos  INTEGER NOT NULL
                    CHECK ( modified_nanos BETWEEN 0 AND 999999999 ),
    deleted         INTEGER NOT NULL DEFAULT 0
                    CHECK ( deleted IN (0, 1) ),
    version         BLOB NOT NULL,

    UNIQUE (folder_id, name)
) STRICT;

CREATE TABLE sync_pending (
    root_id         INTEGER NOT NULL
                    REFERENCES roots(id) ON DELETE CASCADE,
    path            TEXT NOT NULL,
    hash            TEXT NOT NULL CHECK ( length(hash) = 64 ),
    deleted         INTEGER NOT NULL DEFAULT 0
                    CHECK ( deleted IN (0, 1) ),
    version         BLOB NOT NULL,

    PRIMARY KEY (root_id, path)
) STRICT;
