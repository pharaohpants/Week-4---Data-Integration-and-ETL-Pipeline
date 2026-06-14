"""
helper.py
=========
Kumpulan fungsi reusable yang dipakai oleh staging dan warehouse script.
Anggap file ini sebagai "toolkit" — semua alat ada di sini.
"""

import os
import io
import logging
import psycopg2
import pandas as pd
from datetime import datetime
from minio import Minio
from minio.error import S3Error
from dotenv import load_dotenv

load_dotenv()


# ─────────────────────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────────────────────

def setup_logging(pipeline_name: str) -> logging.Logger:
    """
    Buat logger dengan format yang konsisten.

    Args:
        pipeline_name: nama pipeline, misal 'staging' atau 'warehouse'

    Returns:
        Logger object siap pakai
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(name)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    return logging.getLogger(pipeline_name)


# ─────────────────────────────────────────────────────────────
# DATABASE CONNECTION
# ─────────────────────────────────────────────────────────────

def get_pg_connection(host: str, port: int, db: str, user: str, password: str):
    """
    Buat koneksi ke PostgreSQL.

    Returns:
        psycopg2 connection object
    """
    return psycopg2.connect(
        host=host,
        port=port,
        dbname=db,
        user=user,
        password=password,
    )


def get_source_conn():
    """Shortcut: koneksi ke source_db"""
    return get_pg_connection(
        host=os.getenv("SRC_POSTGRES_HOST"),
        port=int(os.getenv("SRC_POSTGRES_PORT")),
        db=os.getenv("SRC_POSTGRES_DB"),
        user=os.getenv("SRC_POSTGRES_USER"),
        password=os.getenv("SRC_POSTGRES_PASSWORD"),
    )


def get_staging_conn():
    """Shortcut: koneksi ke staging_db"""
    return get_pg_connection(
        host=os.getenv("STG_POSTGRES_HOST"),
        port=int(os.getenv("STG_POSTGRES_PORT")),
        db=os.getenv("STG_POSTGRES_DB"),
        user=os.getenv("STG_POSTGRES_USER"),
        password=os.getenv("STG_POSTGRES_PASSWORD"),
    )


def get_warehouse_conn():
    """Shortcut: koneksi ke warehouse_db"""
    return get_pg_connection(
        host=os.getenv("WH_POSTGRES_HOST"),
        port=int(os.getenv("WH_POSTGRES_PORT")),
        db=os.getenv("WH_POSTGRES_DB"),
        user=os.getenv("WH_POSTGRES_USER"),
        password=os.getenv("WH_POSTGRES_PASSWORD"),
    )


def get_log_conn():
    """Shortcut: koneksi ke log_db"""
    return get_pg_connection(
        host=os.getenv("LOG_POSTGRES_HOST"),
        port=int(os.getenv("LOG_POSTGRES_PORT")),
        db=os.getenv("LOG_POSTGRES_DB"),
        user=os.getenv("LOG_POSTGRES_USER"),
        password=os.getenv("LOG_POSTGRES_PASSWORD"),
    )


# ─────────────────────────────────────────────────────────────
# MINIO (OBJECT STORAGE)
# ─────────────────────────────────────────────────────────────

def get_minio_client() -> Minio:
    """
    Buat koneksi ke MinIO.

    Returns:
        Minio client object
    """
    return Minio(
        endpoint=os.getenv("MINIO_ENDPOINT"),
        access_key=os.getenv("MINIO_ACCESS_KEY"),
        secret_key=os.getenv("MINIO_SECRET_KEY"),
        secure=False,
    )


def ensure_bucket_exists(client: Minio, bucket_name: str) -> None:
    """
    Pastikan bucket MinIO sudah ada. Kalau belum, buat dulu.

    Args:
        client: Minio client
        bucket_name: nama bucket
    """
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)


def dump_error_to_minio(df: pd.DataFrame, table_name: str, step: str, logger: logging.Logger) -> None:
    """
    Upload DataFrame yang gagal diproses ke MinIO sebagai file CSV.
    Nama file otomatis menyertakan timestamp supaya tidak tertimpa.

    Args:
        df: DataFrame yang bermasalah
        table_name: nama tabel asal data
        step: nama step pipeline ('staging' atau 'warehouse')
        logger: logger untuk mencatat proses upload
    """
    try:
        client = get_minio_client()
        bucket = os.getenv("MINIO_BUCKET_NAME", "paccafe-error-dump")
        ensure_bucket_exists(client, bucket)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        object_name = f"{step}/{table_name}/{timestamp}.csv"

        # Konversi DataFrame ke bytes CSV
        csv_bytes = df.to_csv(index=False).encode("utf-8")
        csv_stream = io.BytesIO(csv_bytes)

        client.put_object(
            bucket_name=bucket,
            object_name=object_name,
            data=csv_stream,
            length=len(csv_bytes),
            content_type="text/csv",
        )
        logger.info(f"[MinIO] Error data dumped → {bucket}/{object_name}")

    except S3Error as e:
        logger.error(f"[MinIO] Gagal upload error dump: {e}")


# ─────────────────────────────────────────────────────────────
# ETL LOGGING (ke log_db)
# ─────────────────────────────────────────────────────────────

def log_to_db(step: str, component: str, status: str, table_name: str, error_msg: str = None) -> None:
    """
    Simpan catatan log ke tabel etl_log di log_db.

    Args:
        step: 'staging' atau 'warehouse'
        component: nama tabel yang diproses
        status: 'SUCCESS' atau 'FAILED'
        table_name: nama tabel target
        error_msg: pesan error jika gagal (opsional)
    """
    try:
        conn = get_log_conn()
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO public.etl_log (step, component, status, table_name, etl_date, error_msg)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (step, component, status, table_name, datetime.now(), error_msg),
        )
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        # Log ke console saja agar tidak infinite loop
        print(f"[WARNING] Gagal menyimpan log ke DB: {e}")


# ─────────────────────────────────────────────────────────────
# DATA HELPERS
# ─────────────────────────────────────────────────────────────

def read_table_from_db(conn, table_name: str) -> pd.DataFrame:
    """
    Baca seluruh isi tabel dari database ke DataFrame.

    Args:
        conn: psycopg2 connection
        table_name: nama tabel (schema public)

    Returns:
        pandas DataFrame
    """
    query = f"SELECT * FROM public.{table_name}"
    return pd.read_sql(query, conn)


def to_native(val):
    """
    Konversi nilai numpy ke Python native type agar psycopg2 bisa kirim
    ke PostgreSQL dengan benar. NaN dikonversi ke None (SQL NULL).
    """
    import numpy as np
    if val is None:
        return None
    if isinstance(val, float) and (val != val):  # NaN check
        return None
    if isinstance(val, (np.integer,)):
        return int(val)
    if isinstance(val, (np.floating,)):
        return float(val)
    if isinstance(val, (np.bool_,)):
        return bool(val)
    return val


def truncate_and_load(conn, table_name: str, df: pd.DataFrame, logger: logging.Logger) -> None:
    """
    Hapus semua data di tabel lalu insert data baru (full refresh pattern).
    Dipakai di staging agar selalu sync dengan source.

    Args:
        conn: psycopg2 connection ke target DB
        table_name: nama tabel target
        df: DataFrame yang akan di-insert
        logger: logger
    """
    cur = conn.cursor()

    logger.info(f"  Truncating {table_name}...")
    cur.execute(f"TRUNCATE TABLE public.{table_name} CASCADE")

    if df.empty:
        logger.warning(f"  DataFrame kosong, tidak ada data yang di-insert ke {table_name}")
        conn.commit()
        cur.close()
        return

    # Build INSERT query secara dinamis dari nama kolom DataFrame
    columns = ", ".join(df.columns)
    placeholders = ", ".join(["%s"] * len(df.columns))
    insert_query = f"INSERT INTO public.{table_name} ({columns}) VALUES ({placeholders})"

    # Konversi setiap nilai ke native Python type agar psycopg2 tidak salah kirim tipe.
    # Tanpa ini, pandas int64 bisa dikirm sebagai numpy.int64 yang tidak dikenali PostgreSQL
    # dan menyebabkan "integer out of range" atau type mismatch.
    rows = [tuple(to_native(v) for v in row) for row in df.itertuples(index=False, name=None)]
    cur.executemany(insert_query, rows)

    conn.commit()
    cur.close()
    logger.info(f"  ✓ {len(rows)} baris berhasil di-load ke {table_name}")


def upsert_to_warehouse(conn, table_name: str, df: pd.DataFrame, conflict_column: str, logger: logging.Logger) -> None:
    """
    Insert data ke warehouse dengan ON CONFLICT DO NOTHING.
    Artinya: kalau data sudah ada (berdasarkan natural key), skip saja.
    Ini menjaga pipeline bisa dijalankan ulang tanpa duplikasi.

    Args:
        conn: psycopg2 connection ke warehouse_db
        table_name: nama tabel target
        df: DataFrame yang akan di-insert
        conflict_column: kolom yang jadi unique constraint (misal 'nk_customer_id')
        logger: logger
    """
    if df.empty:
        logger.warning(f"  DataFrame kosong, skip upsert ke {table_name}")
        return

    cur = conn.cursor()
    columns = ", ".join(df.columns)
    placeholders = ", ".join(["%s"] * len(df.columns))
    insert_query = (
        f"INSERT INTO public.{table_name} ({columns}) VALUES ({placeholders}) "
        f"ON CONFLICT ({conflict_column}) DO NOTHING"
    )

    rows = [tuple(to_native(v) for v in row) for row in df.itertuples(index=False, name=None)]
    cur.executemany(insert_query, rows)

    conn.commit()
    cur.close()
    logger.info(f"  ✓ {len(rows)} baris diproses ke {table_name} (conflict: skip)")


def timestamp_to_date_id(ts) -> int:
    """
    Konversi timestamp/date ke integer format YYYYMMDD
    untuk dipakai sebagai FK ke dim_date.

    Contoh: datetime(2024, 3, 15) → 20240315

    Args:
        ts: timestamp, date, atau string tanggal

    Returns:
        integer YYYYMMDD
    """
    if pd.isnull(ts):
        return None
    if isinstance(ts, str):
        ts = pd.to_datetime(ts)
    return int(ts.strftime("%Y%m%d"))
