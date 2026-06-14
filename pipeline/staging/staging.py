"""
staging/staging.py
==================
Step 1 dari pipeline: Extract & Load (tanpa transformasi).

Alur:
  Source DB (PostgreSQL) ──┐
                           ├──► Staging DB (PostgreSQL)
  Google Sheets ───────────┘

Pendekatan: Full Refresh — setiap run akan TRUNCATE lalu INSERT ulang.
Ini memastikan staging selalu mencerminkan kondisi terkini dari source.
"""

import os
import sys
import pandas as pd

# Supaya bisa import helper dari folder parent
sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from helper import (
    setup_logging,
    get_source_conn,
    get_staging_conn,
    read_table_from_db,
    truncate_and_load,
    dump_error_to_minio,
    log_to_db,
)
from googleapiclient.discovery import build
from google.oauth2 import service_account
from dotenv import load_dotenv

load_dotenv()

logger = setup_logging("staging")

# Daftar tabel yang diambil dari source_db
SOURCE_TABLES = [
    "customers",
    "employees",
    "orders",
    "order_details",
    "products",
    "inventory_tracking",
]

SCOPES = ["https://www.googleapis.com/auth/spreadsheets.readonly"]


# ─────────────────────────────────────────────────────────────
# EXTRACT
# ─────────────────────────────────────────────────────────────

def extract_from_source(table_name: str) -> pd.DataFrame:
    """
    Baca satu tabel dari source_db ke DataFrame.

    Args:
        table_name: nama tabel di source_db

    Returns:
        DataFrame berisi seluruh data tabel
    """
    logger.info(f"[Extract] Membaca tabel '{table_name}' dari source_db...")
    conn = get_source_conn()
    df = read_table_from_db(conn, table_name)
    conn.close()
    logger.info(f"[Extract] ✓ '{table_name}' — {len(df)} baris ditemukan")
    return df


def extract_from_google_sheets() -> pd.DataFrame:
    """
    Baca data store_branch dari Google Sheets.
    Otomatis mendeteksi nama tab yang tersedia jika nama di .env tidak cocok.
    """
    logger.info("[Extract] Membaca data store_branch dari Google Sheets...")

    credentials_path = os.getenv("GOOGLE_CREDENTIALS_PATH", "pipeline/credentials.json")
    spreadsheet_id = os.getenv("SPREADSHEET_ID")
    sheet_name_env = os.getenv("GOOGLE_SHEET_NAME", "store_branch_paccofee")

    creds = service_account.Credentials.from_service_account_file(
        credentials_path, scopes=SCOPES
    )
    service = build("sheets", "v4", credentials=creds)
    sheet = service.spreadsheets()

    # ── Step 1: Ambil metadata untuk lihat daftar tab yang ada ──
    metadata = sheet.get(spreadsheetId=spreadsheet_id).execute()
    available_tabs = [s["properties"]["title"] for s in metadata.get("sheets", [])]
    logger.info(f"[Extract] Tab tersedia di spreadsheet: {available_tabs}")

    # ── Step 2: Tentukan tab yang akan dipakai ───────────────────
    # Prioritas: cocok persis → cocok case-insensitive → tab pertama
    sheet_name = None
    if sheet_name_env in available_tabs:
        sheet_name = sheet_name_env
    else:
        # Cari yang cocok tanpa case sensitive
        for tab in available_tabs:
            if tab.lower() == sheet_name_env.lower():
                sheet_name = tab
                break

    if sheet_name is None:
        # Pakai tab pertama sebagai fallback
        sheet_name = available_tabs[0]
        logger.warning(
            f"[Extract] Tab '{sheet_name_env}' tidak ditemukan. "
            f"Memakai tab pertama: '{sheet_name}'"
        )
    else:
        logger.info(f"[Extract] Menggunakan tab: '{sheet_name}'")

    # ── Step 3: Ambil data ───────────────────────────────────────
    result = sheet.values().get(
        spreadsheetId=spreadsheet_id,
        range=sheet_name,  # Cukup nama tab tanpa !A:Z jika nama tab tidak mengandung karakter khusus
    ).execute()

    values = result.get("values", [])

    if not values:
        logger.warning("[Extract] Google Sheets kosong atau tidak ditemukan!")
        return pd.DataFrame()

    headers = values[0]
    rows = values[1:]

    df = pd.DataFrame(rows, columns=headers)
    df["store_id"] = pd.to_numeric(df["store_id"], errors="coerce")
    df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce")

    logger.info(f"[Extract] ✓ Google Sheets — {len(df)} baris ditemukan")
    return df


# ─────────────────────────────────────────────────────────────
# LOAD
# ─────────────────────────────────────────────────────────────

def load_to_staging(df: pd.DataFrame, table_name: str) -> None:
    """
    Load DataFrame ke tabel di staging_db (TRUNCATE + INSERT).

    Args:
        df: data yang akan di-load
        table_name: nama tabel tujuan di staging_db
    """
    logger.info(f"[Load] Memuat data ke staging tabel '{table_name}'...")
    conn = get_staging_conn()
    truncate_and_load(conn, table_name, df, logger)
    conn.close()


# ─────────────────────────────────────────────────────────────
# PIPELINE RUNNER
# ─────────────────────────────────────────────────────────────

def run_staging() -> None:
    """
    Jalankan seluruh proses staging:
    1. Extract semua tabel dari source_db → load ke staging_db
    2. Extract store_branch dari Google Sheets → load ke staging_db

    Setiap tabel diproses independen — kalau satu gagal,
    tabel lain tetap dilanjutkan.
    """
    logger.info("=" * 60)
    logger.info("STAGING PIPELINE — MULAI")
    logger.info("=" * 60)

    # ── Step 1: Tabel dari Source DB ─────────────────────────
    for table in SOURCE_TABLES:
        try:
            df = extract_from_source(table)
            load_to_staging(df, table)
            log_to_db(
                step="staging",
                component="source_db",
                status="SUCCESS",
                table_name=table,
            )
        except Exception as e:
            logger.error(f"[ERROR] Gagal memproses tabel '{table}': {e}")
            log_to_db(
                step="staging",
                component="source_db",
                status="FAILED",
                table_name=table,
                error_msg=str(e),
            )
            # Coba dump data yang berhasil di-extract (kalau ada)
            try:
                df_error = extract_from_source(table)
                if not df_error.empty:
                    dump_error_to_minio(df_error, table, "staging", logger)
            except Exception:
                pass  # Kalau extract juga gagal, tidak perlu dump

    # ── Step 2: Google Sheets (store_branch) ─────────────────
    try:
        df_sheets = extract_from_google_sheets()
        load_to_staging(df_sheets, "store_branch")
        log_to_db(
            step="staging",
            component="google_sheets",
            status="SUCCESS",
            table_name="store_branch",
        )
    except Exception as e:
        logger.error(f"[ERROR] Gagal memproses Google Sheets (store_branch): {e}")
        log_to_db(
            step="staging",
            component="google_sheets",
            status="FAILED",
            table_name="store_branch",
            error_msg=str(e),
        )

    logger.info("=" * 60)
    logger.info("STAGING PIPELINE — SELESAI")
    logger.info("=" * 60)
