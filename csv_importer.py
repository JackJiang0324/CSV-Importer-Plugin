#!/usr/bin/env python3
"""
Simple CSV -> SQLite importer with a watch mode.

Usage examples:
  python csv_importer.py --db data.db --csv sample.csv
  python csv_importer.py --db data.db --watch ./incoming
"""
import argparse
import csv
import os
import re
import sqlite3
from urllib.parse import urlparse, unquote
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
from dateutil import parser as dateparser
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

# ------- Utilities

def sanitize_table_name(name: str) -> str:
    name = re.sub(r"[^0-9a-zA-Z_]+", "_", name)
    if name[0].isdigit():
        name = f"t_{name}"
    return name.lower()


def infer_type(val: str):
    if val == "" or val is None:
        return None
    # int?
    try:
        int(val)
        return "INTEGER"
    except Exception:
        pass
    # float?
    try:
        float(val)
        return "REAL"
    except Exception:
        pass
    # date?
    try:
        _ = dateparser.parse(val)
        return "TEXT"  # store dates as ISO strings
    except Exception:
        pass
    return "TEXT"


def unify_column_types(types):
    # types: list of SQL type names or None
    # priority: TEXT > REAL > INTEGER
    final = None
    for t in types:
        if t is None:
            continue
        if final is None:
            final = t
        elif final == "INTEGER" and t == "REAL":
            final = "REAL"
        elif final == "REAL" and t == "INTEGER":
            pass
        elif final == "TEXT":
            pass
        elif t == "TEXT":
            final = "TEXT"
    return final or "TEXT"


# ------- Core import logic

def _map_type_sql(type_name: str, backend: str) -> str:
    if backend == "sqlite":
        return type_name
    if backend == "postgres":
        if type_name == "REAL":
            return "DOUBLE PRECISION"
        return type_name
    if backend == "mysql":
        if type_name == "REAL":
            return "DOUBLE"
        if type_name == "INTEGER":
            return "INT"
        return type_name
    return type_name


def import_csv_to_db(db_url_or_path: str, csv_path: str, table_name: str = None, if_exists: str = "append"):
    """Import CSV into the given DB. db_url_or_path can be:
    - a plain sqlite file path (no scheme)
    - a DB URL like postgresql://user:pass@host:port/dbname or mysql://user:pass@host/dbname
    """
    csv_path = Path(csv_path)
    if not csv_path.exists():
        raise FileNotFoundError(csv_path)
    if table_name is None:
        table_name = sanitize_table_name(csv_path.stem)

    # Load dataframe
    df = pd.read_csv(csv_path)
    columns = [re.sub(r"[^0-9a-zA-Z_]+", "_", c).lower() for c in df.columns]
    df.columns = columns

    # Infer types by sampling up to first 100 rows
    sample = df.head(100)
    col_types = {}
    for col in columns:
        inferred = [infer_type(str(x)) for x in sample[col].fillna("")]
        col_types[col] = unify_column_types(inferred)

    # Normalize date-like columns to ISO strings when appropriate
    for col in columns:
        try:
            ser = pd.to_datetime(df[col], errors="coerce")
            non_na = ser.notna().sum()
            if non_na > 0 and non_na >= (len(df) // 2):
                df[col] = ser.dt.strftime("%Y-%m-%dT%H:%M:%S")
        except Exception:
            pass

    # Decide backend
    if "://" not in db_url_or_path:
        backend = "sqlite"
        sqlite_path = db_url_or_path
    else:
        parsed = urlparse(db_url_or_path)
        scheme = parsed.scheme
        if scheme.startswith("postgres"):
            backend = "postgres"
        elif scheme.startswith("mysql"):
            backend = "mysql"
        else:
            raise ValueError(f"Unsupported DB scheme: {scheme}")

    # Build SQL statements
    cols_def = ", ".join([f"{col} {_map_type_sql(col_types[col], backend)}" for col in columns])
    create_sql = f"CREATE TABLE IF NOT EXISTS {table_name} ({cols_def})"

    placeholder = "?" if backend == "sqlite" else "%s"
    placeholders = ",".join([placeholder for _ in columns])
    insert_sql = f"INSERT INTO {table_name} ({', '.join(columns)}) VALUES ({placeholders})"

    rows = []
    for _, row in df.iterrows():
        tup = []
        for col in columns:
            v = row[col]
            if pd.isna(v):
                tup.append(None)
                continue
            tup.append(v)
        rows.append(tuple(tup))

    # Execute against backend with transaction
    if backend == "sqlite":
        conn = sqlite3.connect(sqlite_path)
        try:
            c = conn.cursor()
            # ensure imported_files table exists for tracking
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS imported_files (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    filename TEXT NOT NULL,
                    sha256 TEXT NOT NULL UNIQUE,
                    imported_at TEXT NOT NULL,
                    rows_count INTEGER
                )
                """
            )
            c.execute(create_sql)
            c.executemany(insert_sql, rows)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    elif backend == "postgres":
        import psycopg
        # psycopg3 accepts a URL directly
        conn = psycopg.connect(db_url_or_path)
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(create_sql)
                    cur.executemany(insert_sql, rows)
        finally:
            conn.close()
    elif backend == "mysql":
        import pymysql
        parsed = urlparse(db_url_or_path)
        user = unquote(parsed.username) if parsed.username else None
        password = unquote(parsed.password) if parsed.password else None
        host = parsed.hostname or "localhost"
        port = parsed.port or 3306
        dbname = parsed.path.lstrip('/') if parsed.path else None
        conn = pymysql.connect(host=host, user=user, password=password, database=dbname, port=port)
        try:
            with conn.cursor() as cur:
                cur.execute(create_sql)
                cur.executemany(insert_sql, rows)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    else:
        raise RuntimeError("Unhandled backend")

    print(f"Imported {len(rows)} rows into {table_name} using {db_url_or_path}")


# ------- Watch mode

class CSVHandler(FileSystemEventHandler):
    def __init__(self, db_path: str, dest_dir: str = None):
        self.db_path = db_path
        self.dest_dir = Path(dest_dir) if dest_dir else None

    def on_created(self, event):
        if event.is_directory:
            return
        path = Path(event.src_path)
        if path.suffix.lower() != ".csv":
            return
        try:
            # wait briefly for file to be fully written
            time.sleep(0.5)
            print(f"Detected new CSV: {path}")
            import_csv_to_db(self.db_path, path)
            if self.dest_dir:
                target = self.dest_dir / path.name
                path.rename(target)
                print(f"Moved processed file to {target}")
        except Exception as e:
            print(f"Failed to import {path}: {e}")


def watch_folder(db_path: str, folder: str, processed_dir: str = None):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    if processed_dir:
        Path(processed_dir).mkdir(parents=True, exist_ok=True)
    event_handler = CSVHandler(db_path, processed_dir)
    observer = Observer()
    observer.schedule(event_handler, str(folder), recursive=False)
    observer.start()
    print(f"Watching {folder} for new CSV files. Ctrl-C to stop.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()


# ------- CLI

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--db", help="SQLite DB file path (legacy)")
    p.add_argument("--db-url", help="Database URL (e.g. sqlite:///data.db or postgresql+psycopg://user:pass@host/db)")
    p.add_argument("--csv", help="Path to a CSV file to import (one-shot)")
    p.add_argument("--watch", help="Folder to watch for new CSV files")
    p.add_argument("--processed", help="Folder to move processed files into when watching")
    p.add_argument("--table", help="Optional table name to use")
    p.add_argument("--force", action="store_true", help="Force re-import even if file was imported before")
    args = p.parse_args()

    if args.csv and args.watch:
        print("Provide either --csv or --watch, not both")
        return
    if not args.csv and not args.watch:
        print("Provide either --csv or --watch")
        return

    # Decide DB connection: prefer --db-url, otherwise fall back to --db (sqlite path)
    db_target = args.db_url if args.db_url else args.db
    if not db_target:
        print("Provide --db-url or --db (sqlite file path)")
        return

    if args.csv:
        # For sqlite backend, check file hash unless --force
        if "://" not in db_target and not args.force:
            # compute sha256 of CSV
            import hashlib

            with open(args.csv, "rb") as fh:
                data = fh.read()
            sha = hashlib.sha256(data).hexdigest()
            # check imported_files table
            try:
                conn = sqlite3.connect(db_target)
                cur = conn.cursor()
                cur.execute(
                    "CREATE TABLE IF NOT EXISTS imported_files (id INTEGER PRIMARY KEY AUTOINCREMENT, filename TEXT NOT NULL, sha256 TEXT NOT NULL UNIQUE, imported_at TEXT NOT NULL, rows_count INTEGER)"
                )
                cur.execute("SELECT id FROM imported_files WHERE sha256=?", (sha,))
                exists = cur.fetchone()
                conn.close()
                if exists:
                    print(f"Skipping import: file {args.csv} already imported (sha256={sha})")
                    return
            except Exception:
                # if the check fails, fall back to attempting import
                pass

        import_csv_to_db(db_target, args.csv, args.table)
        # after successful import, record sha (for sqlite)
        if "://" not in db_target:
            try:
                import hashlib
                with open(args.csv, "rb") as fh:
                    data = fh.read()
                sha = hashlib.sha256(data).hexdigest()
                conn = sqlite3.connect(db_target)
                cur = conn.cursor()
                now = datetime.utcnow().isoformat()
                # rows count: try reading quickly
                try:
                    df = pd.read_csv(args.csv)
                    rows_count = len(df)
                except Exception:
                    rows_count = None
                cur.execute("INSERT OR IGNORE INTO imported_files (filename, sha256, imported_at, rows_count) VALUES (?, ?, ?, ?)", (os.path.basename(args.csv), sha, now, rows_count))
                conn.commit()
                conn.close()
            except Exception as e:
                print(f"Warning: could not write imported_files record: {e}")
    else:
        watch_folder(db_target, args.watch, args.processed)


if __name__ == "__main__":
    main()
