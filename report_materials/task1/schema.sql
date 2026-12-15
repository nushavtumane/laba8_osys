PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS inodes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    path TEXT UNIQUE NOT NULL,
    mode INTEGER NOT NULL,
    uid INTEGER NOT NULL,
    gid INTEGER NOT NULL,
    size INTEGER DEFAULT 0,
    atime REAL NOT NULL,
    mtime REAL NOT NULL,
    ctime REAL NOT NULL,
    nlink INTEGER DEFAULT 1
);

CREATE TABLE IF NOT EXISTS blocks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id INTEGER NOT NULL,
    chunk_index INTEGER NOT NULL,
    data BLOB,
    FOREIGN KEY (file_id) REFERENCES inodes(id) ON DELETE CASCADE,
    UNIQUE(file_id, chunk_index)
);

CREATE INDEX IF NOT EXISTS idx_inodes_path ON inodes(path);
CREATE INDEX IF NOT EXISTS idx_blocks_file_id ON blocks(file_id);
