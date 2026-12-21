"""Offline, backup-first SQLite format upgrades for recovery rehearsals."""

import sqlite3
from contextlib import closing
from pathlib import Path

V1 = """
CREATE TABLE drills(
 ref TEXT PRIMARY KEY, tenant TEXT NOT NULL, audience TEXT NOT NULL,
 epoch INTEGER NOT NULL, creator TEXT NOT NULL, packet BLOB NOT NULL, opened INTEGER NOT NULL,
 reviewer TEXT, operator TEXT, witness TEXT, state TEXT NOT NULL, fenced INTEGER,
 wave INTEGER DEFAULT 0, receipt BLOB, UNIQUE(tenant,audience,epoch));
CREATE TABLE journal(ref TEXT REFERENCES drills(ref), effect TEXT, fingerprint TEXT NOT NULL, wave INTEGER NOT NULL,
 PRIMARY KEY(ref,effect));
PRAGMA user_version=1;
"""
UPGRADES = {
    2: (
        "CREATE TABLE scopes(tenant TEXT,audience TEXT,ref TEXT REFERENCES drills(ref),frozen INTEGER NOT NULL,anchor TEXT,PRIMARY KEY(tenant,audience))",
        "INSERT INTO scopes SELECT tenant,audience,ref,1,NULL FROM drills WHERE (tenant,audience,epoch) IN (SELECT tenant,audience,MAX(epoch) FROM drills GROUP BY tenant,audience)",
        "UPDATE drills SET state='archived'",
        "CREATE INDEX drill_states ON drills(tenant,audience,state)",
    )
}
CURRENT = max(UPGRADES)
SCHEMA = (
    V1
    + "".join(sql + ";" for target in range(2, CURRENT + 1) for sql in UPGRADES[target])
    + f"PRAGMA user_version={CURRENT};"
)


def version(db: sqlite3.Connection) -> int:
    return int(db.execute("PRAGMA user_version").fetchone()[0])


def validate(db: sqlite3.Connection) -> None:
    if (
        db.execute("PRAGMA integrity_check").fetchone()[0] != "ok"
        or db.execute("PRAGMA foreign_key_check").fetchone() is not None
        or db.execute("SELECT service FROM config").fetchone()[0] != "offset-harbor/v1"
    ):
        raise ValueError("incompatible database")


def upgrade(path: Path, backup: Path) -> int:
    """Use with service stopped. Lock out writers and back up via a separate reader."""
    from .service import open_db

    with closing(open_db(path)) as db:
        db.execute("BEGIN IMMEDIATE")
        validate(db)
        original = version(db)
        if original == CURRENT:
            return original
        if not 1 <= original < CURRENT:
            raise ValueError("unsupported database version")
        backup.touch(mode=0o600, exist_ok=False)
        with closing(open_db(path)) as reader, closing(open_db(backup)) as dst:
            reader.backup(dst)
            validate(dst)
            if version(dst) != original:
                raise ValueError("invalid pre-upgrade backup")
            dst.execute("PRAGMA journal_mode=DELETE")
        for target in range(original + 1, CURRENT + 1):
            for statement in UPGRADES[target]:
                db.execute(statement)
            db.execute(f"PRAGMA user_version={target}")
        db.execute("DELETE FROM pending")
        validate(db)
        db.commit()
        return version(db)
