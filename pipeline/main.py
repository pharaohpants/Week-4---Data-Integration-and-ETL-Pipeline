"""
main.py
=======
Entry point pipeline PacCafe.

Mengorkestrasi dua proses utama secara berurutan:
  1. Staging  — Source DB + Google Sheets → Staging DB
  2. Warehouse — Staging DB → Warehouse DB (Star Schema)

Cara menjalankan:
  python pipeline/main.py
"""

import sys
import os
from datetime import datetime

# Pastikan folder pipeline ada di path
sys.path.append(os.path.dirname(__file__))

from helper import setup_logging, log_to_db
from staging.staging import run_staging
from warehouse.warehouse import run_warehouse

logger = setup_logging("main")


def main():
    start_time = datetime.now()

    logger.info("╔══════════════════════════════════════════════════════════╗")
    logger.info("║           PACCAFE DATA PIPELINE — START                 ║")
    logger.info(f"║  Waktu mulai: {start_time.strftime('%Y-%m-%d %H:%M:%S')}                       ║")
    logger.info("╚══════════════════════════════════════════════════════════╝")

    # ── PHASE 1: STAGING ─────────────────────────────────────
    logger.info("\n▶ PHASE 1: STAGING")
    try:
        run_staging()
        log_to_db("main", "staging_phase", "SUCCESS", "all")
    except Exception as e:
        logger.error(f"[FATAL] Staging phase gagal total: {e}")
        log_to_db("main", "staging_phase", "FAILED", "all", str(e))
        logger.error("Pipeline dihentikan karena staging gagal.")
        sys.exit(1)

    # ── PHASE 2: WAREHOUSE ───────────────────────────────────
    logger.info("\n▶ PHASE 2: WAREHOUSE")
    try:
        run_warehouse()
        log_to_db("main", "warehouse_phase", "SUCCESS", "all")
    except Exception as e:
        logger.error(f"[FATAL] Warehouse phase gagal total: {e}")
        log_to_db("main", "warehouse_phase", "FAILED", "all", str(e))
        sys.exit(1)

    # ── SELESAI ───────────────────────────────────────────────
    end_time = datetime.now()
    duration = (end_time - start_time).seconds

    logger.info("\n╔══════════════════════════════════════════════════════════╗")
    logger.info("║           PACCAFE DATA PIPELINE — DONE ✓               ║")
    logger.info(f"║  Durasi: {duration} detik                                      ║")
    logger.info("╚══════════════════════════════════════════════════════════╝")


if __name__ == "__main__":
    main()
