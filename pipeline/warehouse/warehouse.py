"""
warehouse/warehouse.py
=======================
Step 2 dari pipeline: Extract, Transform & Load (ETL penuh).

Alur:
  Staging DB (raw data) ──► Transform ──► Warehouse DB (Star Schema)

Transformasi yang dilakukan:
  - Cast tipe data (varchar → numeric, boolean, dll)
  - Generate UUID sebagai surrogate key
  - Lookup surrogate key antar dimensi
  - Konversi timestamp → date_id (int YYYYMMDD) untuk FK ke dim_date
"""

import os
import sys
import uuid
import pandas as pd
import numpy as np

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from helper import (
    setup_logging,
    get_staging_conn,
    get_warehouse_conn,
    read_table_from_db,
    upsert_to_warehouse,
    dump_error_to_minio,
    log_to_db,
    timestamp_to_date_id,
)
from dotenv import load_dotenv

load_dotenv()

logger = setup_logging("warehouse")


# ─────────────────────────────────────────────────────────────
# HELPER: LOAD SEMUA STAGING TABLE SEKALI
# ─────────────────────────────────────────────────────────────

def load_all_staging() -> dict:
    """
    Baca semua tabel dari staging_db sekaligus ke dalam dictionary.
    Tujuannya agar tidak bolak-balik buka koneksi per tabel.

    Returns:
        dict berisi DataFrame untuk setiap tabel staging
    """
    logger.info("[Staging] Membaca semua tabel dari staging_db...")
    conn = get_staging_conn()

    tables = [
        "customers", "employees", "orders", "order_details",
        "products", "inventory_tracking", "store_branch",
    ]
    data = {t: read_table_from_db(conn, t) for t in tables}
    conn.close()

    for t, df in data.items():
        logger.info(f"  ✓ {t}: {len(df)} baris")
    return data


# ─────────────────────────────────────────────────────────────
# TRANSFORM & LOAD: DIMENSI
# ─────────────────────────────────────────────────────────────

def process_dim_customers(stg: dict) -> pd.DataFrame:
    """
    Transform tabel customers dari staging → dim_customers.

    Transformasi:
    - Rename customer_id → nk_customer_id (natural key)
    - Generate UUID sebagai sk_customer_id (surrogate key)
    - loyalty_points dikonversi ke numeric

    Returns:
        DataFrame siap di-insert ke dim_customers
    """
    logger.info("[Transform] dim_customers...")
    df = stg["customers"].copy()

    df = df.rename(columns={"customer_id": "nk_customer_id"})
    df["sk_customer_id"] = [str(uuid.uuid4()) for _ in range(len(df))]
    df["loyalty_points"] = pd.to_numeric(df["loyalty_points"], errors="coerce")

    cols = ["sk_customer_id", "nk_customer_id", "first_name", "last_name",
            "email", "phone", "loyalty_points", "created_at"]
    return df[cols]


def process_dim_employees(stg: dict) -> pd.DataFrame:
    """
    Transform tabel employees dari staging → dim_employees.

    Transformasi:
    - hire_date dikonversi ke date_id (int YYYYMMDD) karena di warehouse
      kolom hire_date bertipe int4 (referensi ke dim_date)
    """
    logger.info("[Transform] dim_employees...")
    df = stg["employees"].copy()

    df = df.rename(columns={"employee_id": "nk_employee_id"})
    df["sk_employee_id"] = [str(uuid.uuid4()) for _ in range(len(df))]
    df["hire_date"] = df["hire_date"].apply(timestamp_to_date_id)

    cols = ["sk_employee_id", "nk_employee_id", "first_name", "last_name",
            "hire_date", "role", "email", "created_at"]
    return df[cols]


def process_dim_store_branch(stg: dict) -> pd.DataFrame:
    """
    Transform tabel store_branch dari staging → dim_store_branch.
    Data ini berasal dari Google Sheets.
    """
    logger.info("[Transform] dim_store_branch...")
    df = stg["store_branch"].copy()

    df = df.rename(columns={"store_id": "nk_store_id"})
    df["sk_store_id"] = [str(uuid.uuid4()) for _ in range(len(df))]
    df["nk_store_id"] = pd.to_numeric(df["nk_store_id"], errors="coerce")

    cols = ["sk_store_id", "nk_store_id", "store_name", "created_at"]
    return df[cols]


def process_dim_products(stg: dict, dim_store_branch: pd.DataFrame) -> pd.DataFrame:
    """
    Transform tabel products dari staging → dim_products.

    Transformasi:
    - unit_price & cost_price: varchar → numeric
    - in_stock: varchar ('true'/'false') → boolean
    - store_branch: nama cabang (varchar) → sk_store_branch (UUID)
      dengan cara lookup ke dim_store_branch yang sudah diproses

    Args:
        stg: dictionary staging data
        dim_store_branch: DataFrame dim_store_branch (untuk lookup SK)
    """
    logger.info("[Transform] dim_products...")
    df = stg["products"].copy()

    # Cast tipe data
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
    df["cost_price"] = pd.to_numeric(df["cost_price"], errors="coerce")
    df["in_stock"] = df["in_stock"].str.strip().str.lower().map(
        {"true": True, "false": False, "1": True, "0": False, "yes": True, "no": False}
    )

    # Lookup surrogate key store_branch
    # Buat mapping: store_name → sk_store_id
    store_map = dim_store_branch.set_index("store_name")["sk_store_id"].to_dict()
    df["sk_store_branch"] = df["store_branch"].map(store_map)
    # NaN hasil lookup yang gagal harus jadi None (bukan float NaN)
    # agar PostgreSQL tidak salah baca tipe data sebagai double precision
    df["sk_store_branch"] = df["sk_store_branch"].where(df["sk_store_branch"].notna(), None)

    df = df.rename(columns={"product_id": "nk_product_id"})
    df["sk_product_id"] = [str(uuid.uuid4()) for _ in range(len(df))]

    cols = ["sk_product_id", "nk_product_id", "product_name", "category",
            "unit_price", "cost_price", "in_stock", "sk_store_branch", "created_at"]
    return df[cols]


# ─────────────────────────────────────────────────────────────
# TRANSFORM & LOAD: FACT TABLES
# ─────────────────────────────────────────────────────────────

def process_fct_order(stg: dict, dim_customers: pd.DataFrame,
                      dim_employees: pd.DataFrame, dim_products: pd.DataFrame) -> pd.DataFrame:
    """
    Transform orders + order_details dari staging → fct_order.

    Langkah:
    1. Join orders dengan order_details (satu order bisa banyak produk)
    2. Lookup surrogate key dari setiap dimensi
    3. Konversi order_date ke date_id

    Args:
        stg: dictionary staging data
        dim_customers: untuk lookup sk_customer_id
        dim_employees: untuk lookup sk_employee_id
        dim_products: untuk lookup sk_product_id
    """
    logger.info("[Transform] fct_order...")

    orders = stg["orders"].copy()
    details = stg["order_details"].copy()

    # Join: setiap baris fact = satu baris order_detail
    df = pd.merge(orders, details, on="order_id", how="inner",
                  suffixes=("_order", "_detail"))

    # Lookup surrogate keys
    cust_map = dim_customers.set_index("nk_customer_id")["sk_customer_id"].to_dict()
    emp_map = dim_employees.set_index("nk_employee_id")["sk_employee_id"].to_dict()
    prod_map = dim_products.set_index("nk_product_id")["sk_product_id"].to_dict()

    df["sk_customer_id"] = df["customer_id"].map(cust_map)
    df["sk_employee_id"] = df["employee_id"].map(emp_map)
    df["sk_product_id"] = df["product_id"].map(prod_map)

    # Konversi tanggal ke date_id
    df["order_date"] = df["order_date"].apply(timestamp_to_date_id)

    # Surrogate key untuk fact table
    df["sk_order_id"] = [str(uuid.uuid4()) for _ in range(len(df))]

    # Rename natural key
    df = df.rename(columns={"order_detail_id": "nk_order_id"})

    # Pilih kolom sesuai skema warehouse
    # Catatan: unit_price hanya ada di order_details (bukan orders),
    # sehingga setelah merge tidak mendapat suffix _detail → namanya tetap unit_price
    # Yang mendapat suffix adalah: created_at (_order, _detail)
    cols = [
        "sk_order_id", "nk_order_id", "sk_employee_id", "sk_customer_id",
        "sk_product_id", "order_date", "total_amount", "quantity",
        "unit_price", "subtotal", "payment_method", "order_status", "created_at_order",
    ]
    df = df[cols].rename(columns={
        "created_at_order": "created_at",
    })

    return df


def process_fct_inventory(stg: dict, dim_products: pd.DataFrame) -> pd.DataFrame:
    """
    Transform inventory_tracking dari staging → fct_inventory.

    Transformasi:
    - change_date (timestamp) → date_id (int YYYYMMDD)
    - product_id → sk_product_id via lookup ke dim_products
    """
    logger.info("[Transform] fct_inventory...")
    df = stg["inventory_tracking"].copy()

    # Lookup surrogate key produk
    prod_map = dim_products.set_index("nk_product_id")["sk_product_id"].to_dict()
    df["sk_product_id"] = df["product_id"].map(prod_map)

    # Konversi tanggal ke date_id
    df["change_date"] = df["change_date"].apply(timestamp_to_date_id)

    df = df.rename(columns={"tracking_id": "nk_tracking_id"})
    df["sk_tracking_id"] = [str(uuid.uuid4()) for _ in range(len(df))]

    cols = ["sk_tracking_id", "nk_tracking_id", "sk_product_id",
            "quantity_change", "change_date", "reason", "created_at"]
    return df[cols]


# ─────────────────────────────────────────────────────────────
# PIPELINE RUNNER
# ─────────────────────────────────────────────────────────────

def run_warehouse() -> None:
    """
    Jalankan seluruh proses warehouse ETL:
    1. Baca semua data dari staging
    2. Transform & Load dimensi (urutan penting! store dulu sebelum products)
    3. Transform & Load fact tables

    Setiap tabel diproses dengan error handling independen.
    Data gagal akan di-dump ke MinIO.
    """
    logger.info("=" * 60)
    logger.info("WAREHOUSE PIPELINE — MULAI")
    logger.info("=" * 60)

    # ── Step 0: Baca staging data ────────────────────────────
    try:
        stg = load_all_staging()
    except Exception as e:
        logger.error(f"[FATAL] Gagal membaca staging: {e}")
        log_to_db("warehouse", "staging_read", "FAILED", "all", str(e))
        return

    wh_conn = get_warehouse_conn()

    # ── Step 1: dim_store_branch (harus duluan, diperlukan oleh dim_products) ──
    dim_store_branch = None
    try:
        dim_store_branch = process_dim_store_branch(stg)
        upsert_to_warehouse(wh_conn, "dim_store_branch", dim_store_branch, "nk_store_id", logger)
        log_to_db("warehouse", "transform_load", "SUCCESS", "dim_store_branch")
    except Exception as e:
        wh_conn.rollback()  # Reset state koneksi agar step berikutnya tidak ikut gagal
        logger.error(f"[ERROR] dim_store_branch gagal: {e}")
        log_to_db("warehouse", "transform_load", "FAILED", "dim_store_branch", str(e))
        if stg.get("store_branch") is not None:
            dump_error_to_minio(stg["store_branch"], "dim_store_branch", "warehouse", logger)

    # ── Step 2: dim_customers ────────────────────────────────
    dim_customers = None
    try:
        dim_customers = process_dim_customers(stg)
        upsert_to_warehouse(wh_conn, "dim_customers", dim_customers, "nk_customer_id", logger)
        log_to_db("warehouse", "transform_load", "SUCCESS", "dim_customers")
    except Exception as e:
        wh_conn.rollback()
        logger.error(f"[ERROR] dim_customers gagal: {e}")
        log_to_db("warehouse", "transform_load", "FAILED", "dim_customers", str(e))
        dump_error_to_minio(stg["customers"], "dim_customers", "warehouse", logger)

    # ── Step 3: dim_employees ────────────────────────────────
    dim_employees = None
    try:
        dim_employees = process_dim_employees(stg)
        upsert_to_warehouse(wh_conn, "dim_employees", dim_employees, "nk_employee_id", logger)
        log_to_db("warehouse", "transform_load", "SUCCESS", "dim_employees")
    except Exception as e:
        wh_conn.rollback()
        logger.error(f"[ERROR] dim_employees gagal: {e}")
        log_to_db("warehouse", "transform_load", "FAILED", "dim_employees", str(e))
        dump_error_to_minio(stg["employees"], "dim_employees", "warehouse", logger)

    # ── Step 4: dim_products (butuh dim_store_branch) ────────
    dim_products = None
    try:
        if dim_store_branch is None:
            raise ValueError("dim_store_branch belum tersedia, skip dim_products")
        dim_products = process_dim_products(stg, dim_store_branch)
        upsert_to_warehouse(wh_conn, "dim_products", dim_products, "nk_product_id", logger)
        log_to_db("warehouse", "transform_load", "SUCCESS", "dim_products")
    except Exception as e:
        wh_conn.rollback()
        logger.error(f"[ERROR] dim_products gagal: {e}")
        log_to_db("warehouse", "transform_load", "FAILED", "dim_products", str(e))
        dump_error_to_minio(stg["products"], "dim_products", "warehouse", logger)

    # ── Step 5: fct_order ────────────────────────────────────
    try:
        if any(d is None for d in [dim_customers, dim_employees, dim_products]):
            raise ValueError("Satu atau lebih dimensi belum tersedia, skip fct_order")
        fct_order = process_fct_order(stg, dim_customers, dim_employees, dim_products)
        upsert_to_warehouse(wh_conn, "fct_order", fct_order, "nk_order_id", logger)
        log_to_db("warehouse", "transform_load", "SUCCESS", "fct_order")
    except Exception as e:
        wh_conn.rollback()
        logger.error(f"[ERROR] fct_order gagal: {e}")
        log_to_db("warehouse", "transform_load", "FAILED", "fct_order", str(e))
        dump_error_to_minio(stg["orders"], "fct_order", "warehouse", logger)

    # ── Step 6: fct_inventory ────────────────────────────────
    try:
        if dim_products is None:
            raise ValueError("dim_products belum tersedia, skip fct_inventory")
        fct_inventory = process_fct_inventory(stg, dim_products)
        upsert_to_warehouse(wh_conn, "fct_inventory", fct_inventory, "nk_tracking_id", logger)
        log_to_db("warehouse", "transform_load", "SUCCESS", "fct_inventory")
    except Exception as e:
        wh_conn.rollback()
        logger.error(f"[ERROR] fct_inventory gagal: {e}")
        log_to_db("warehouse", "transform_load", "FAILED", "fct_inventory", str(e))
        dump_error_to_minio(stg["inventory_tracking"], "fct_inventory", "warehouse", logger)

    wh_conn.close()

    logger.info("=" * 60)
    logger.info("WAREHOUSE PIPELINE — SELESAI")
    logger.info("=" * 60)
