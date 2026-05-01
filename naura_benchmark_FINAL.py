"""
=============================================================
 naura_benchmark_FINAL.py
 Research : Architectural Trade-offs in Serverless PostgreSQL
 Title    : Neon vs Supabase — Scale-Factor RFM Retail Benchmark
 Author   : Naura — PRADITA University, Jakarta
 Version  : FINAL (Best-of-Both — merged dari naura_benchmark.py + rfm_neon_supabase/)
=============================================================

 KENAPA FILE INI "FINAL":
   ┌──────────────────────────────────────────────────────────────┐
   │ naura_benchmark.py       → Scale-factor (SF1/SF5/SF10) ✅   │
   │ (dari Stephen)              Data generation built-in    ✅   │
   │                             Resume/cold-start handling  ✅   │
   │                             Tapi: schema beda dari zip  ⚠️   │
   │                             Tapi: queries kurang realis ⚠️   │
   │                                                              │
   │ rfm_neon_supabase/ (zip) → Schema lebih kaya (FK, status) ✅ │
   │                            Queries lebih realistis      ✅   │
   │                            Data Jakarta lebih detail    ✅   │
   │                            Analisis statistik lengkap   ✅   │
   │                            Tapi: tidak ada scale factor ⚠️   │
   │                            Tapi: tidak ada resume mode  ⚠️   │
   └──────────────────────────────────────────────────────────────┘
   File ini MENGGABUNGKAN keduanya:
   ✅ Scale-factor SF1/SF5/SF10 dari naura_benchmark.py
   ✅ Resume mode & cold-start detection dari naura_benchmark.py
   ✅ Schema kaya (status, channel, is_weekend) dari zip
   ✅ Queries realistis Jakarta (nama Indonesia, wilayah) dari zip
   ✅ Statistical analysis (Wilcoxon, Bootstrap CI) dari zip
   ✅ Grafik untuk paper dari zip
   ✅ Satu file — tidak perlu urus urutan eksekusi

 HOW TO USE:
   1. Install dependencies:
        pip install psycopg2-binary pandas scipy matplotlib python-dotenv

   2. Set connection strings (environment variable ATAU file .env):
        Windows:
          set NEON_DSN=postgresql://user:pass@host/dbname?sslmode=require
          set SUPABASE_DSN=postgresql://user:pass@host:6543/postgres
        Mac/Linux:
          export NEON_DSN="postgresql://user:pass@host/dbname?sslmode=require"
          export SUPABASE_DSN="postgresql://user:pass@host:6543/postgres"

      ⚠️  Supabase: gunakan Transaction Pooler (port 6543 / PgBouncer) sesuai blueprint
          Alasan ilmiah: paper mengukur arsitektur platform termasuk pooler behavior

   3. Jalankan benchmark per platform:
        python naura_benchmark_FINAL.py --platform neon --sf 1 5 10 20
        python naura_benchmark_FINAL.py --platform supabase --sf 1 5 10 20

   4. Resume otomatis jika terputus:
        Jalankan perintah yang sama → script melanjut dari run terakhir

   5. Analisis & grafik:
        python naura_benchmark_FINAL.py --analyze
        python naura_benchmark_FINAL.py --analyze --input results/neon_results.csv results/supabase_results.csv

 OUTPUT:
   results/neon_results.csv        — raw benchmark data Neon
   results/supabase_results.csv    — raw benchmark data Supabase
   results/exception_catalog.csv  — cold-start & anomali events
   results/logs/log_<platform>.log — log lengkap per sesi
   results/paper_table.csv         — tabel statistik siap paper (setelah --analyze)
   results/figures/                — grafik PNG siap paper

 DESIGN DECISIONS UNTUK PAPER:
   • Supabase: PgBouncer port 6543 → mengukur arsitektur platform termasuk pooler behavior
   • Neon: direct connection → mengukur platform architecture murni
   • seed=42 → reproducible dataset
   • 30 runs per query per SF → cukup untuk Wilcoxon + bootstrap CI 95%
   • 2 warmup runs dibuang → eliminasi cold-start pertama
   • Cooling 500ms antar run → sesuai blueprint
   • Cold-start flag: latency > 3× median → exclude & replace (via detect_coldstart())
   • Scale factors SF1/SF5/SF10/SF20 → mengukur scalability hingga stress test ekstrem
   • Wilcoxon signed-rank test + Bonferroni → robust non-parametric comparison
=============================================================
"""

import psycopg2
import psycopg2.extras
import time
import os
import csv
import gc
import sys
import socket
import random
import argparse
import logging
import statistics
import math
from datetime import datetime, timedelta, date

# ── Optional imports (untuk --analyze) ───────────────────────────────────────
try:
    import pandas as pd
    import numpy as np
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from scipy import stats as scipy_stats
    HAS_ANALYSIS_DEPS = True
except ImportError:
    HAS_ANALYSIS_DEPS = False

# ── Load .env jika ada ────────────────────────────────────────────────────────
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass  # python-dotenv opsional

# ══════════════════════════════════════════════════════════════════════════════
#  KONFIGURASI
# ══════════════════════════════════════════════════════════════════════════════

NEON_DSN     = os.environ.get("NEON_DSN", "")
SUPABASE_DSN = os.environ.get("SUPABASE_DSN", "")

RESULTS_DIR = "results"
LOG_DIR     = os.path.join(RESULTS_DIR, "logs")
FIGURES_DIR = os.path.join(RESULTS_DIR, "figures")

# ── Benchmark parameters ──────────────────────────────────────────────────────
N_RUNS        = 30     # target valid runs per query-SF combination
WARMUP_RUNS   = 2      # warmup runs dibuang (eliminasi first cold-start)
COOLING_SEC   = 0.5    # jeda antar run — 500ms sesuai blueprint
COLDSTART_MUL = 3.0    # latency > N× median → flagged as cold-start

# ── Scale factor config ───────────────────────────────────────────────────────
# SF1  ≈  50K member,  500K transaction,  ~300 MB
# SF5  ≈  50K member,  2.5M transaction, ~1.5 GB
# SF10 ≈  50K member,  5M transaction,   ~3.0 GB
# SF20 ≈  50K member, 10M transaction,   ~6.0 GB  ← stress test ekstrem
BASE_TRANSACTIONS = 500_000
BASE_MEMBERS      = 50_000
BASE_PRODUCTS     = 500
BASE_TENANTS      = 20

SF_SIZE_MB = {1: 300, 5: 1500, 10: 3000, 20: 6000}

# ── Reference date untuk kalkulasi Recency ────────────────────────────────────
REFERENCE_DATE = "2024-07-01"

# ── Pricing constants (untuk estimasi cost di analisis) ───────────────────────
NEON_COMPUTE_RATE     = 0.000016     # $ per vCPU-second
SUPABASE_COMPUTE_RATE = 0.000013328  # $ per vCPU-second (Pro plan estimasi)

# ── Master data Indonesia (Jakarta context) ───────────────────────────────────
FIRST_NAMES = [
    "Budi","Siti","Ahmad","Dewi","Rizki","Nadia","Andi","Rina","Fahmi","Putri",
    "Dika","Lestari","Agus","Fitriani","Hendra","Wulandari","Irfan","Yuliana",
    "Bagas","Ayu","Doni","Citra","Eko","Hasna","Galih","Intan","Joko","Kartika",
    "Kevin","Layla","Maulana","Mega","Naufal","Pandu","Rafi","Salsa","Taufik",
    "Ulfa","Vino","Winda","Yasmin","Zahra","Arif","Bella","Candra","Desy",
    "Edwin","Feby","Gilang","Hani",
]
LAST_NAMES = [
    "Santoso","Wijaya","Kusuma","Permata","Setiawan","Rahardjo","Utama",
    "Prasetyo","Hidayat","Nugroho","Saputra","Laksana","Wahyu","Purnomo",
    "Susanto","Hartono","Gunawan","Sutrisno","Firmansyah","Halim","Salim",
    "Kurniawan","Budiman","Haryanto","Wibowo","Soetopo","Putra","Aditya",
    "Surya","Cahyadi","Darmawan","Fauzi","Ginting",
]
JAKARTA_AREAS = {
    "Jakarta Pusat"   : ["Gambir","Sawah Besar","Kemayoran","Menteng","Tanah Abang","Senen"],
    "Jakarta Utara"   : ["Penjaringan","Tanjung Priok","Koja","Cilincing","Kelapa Gading"],
    "Jakarta Selatan" : ["Tebet","Setiabudi","Mampang Prapatan","Kebayoran Baru","Jagakarsa"],
    "Jakarta Timur"   : ["Matraman","Pulogadung","Jatinegara","Duren Sawit","Kramat Jati"],
    "Jakarta Barat"   : ["Tambora","Grogol Petamburan","Palmerah","Kebon Jeruk","Cengkareng"],
    "Kepulauan Seribu": ["Pulau Seribu Utara","Pulau Seribu Selatan"],
}
TENANT_TYPES  = ["Supermarket","Fashion Store","Electronics","F&B",
                  "Health & Beauty","Sport Shop","Automotive","General Store"]
TENANT_NAMES  = [
    "Toko Maju Jaya","Resto Nusantara","Butik Elegan","Elektronik Prima",
    "Apotek Sehat","Warung Barokah","Fashion House","Gadget Zone","Dapur Ibu",
    "Klinik Kecantikan","Toko Serba Ada","Kedai Kopi Nusantara","Butik Modern",
    "Toko Buku Pintar","Restoran Padang","Salon Indah","Toko Oleh-Oleh",
    "Minimarket Jaya","Warung Makan Sedap","Pusat Elektronik",
]
PRODUCT_CATEGORIES = {
    "Elektronik"       : ["Smartphone","Laptop","Tablet","Headphone","Smartwatch",
                          "Power Bank","Speaker Bluetooth","Kamera"],
    "Fashion Pria"     : ["Kemeja","Celana Chino","Sepatu Sneakers","Dompet","Jaket","Topi"],
    "Fashion Wanita"   : ["Dress","Blouse","Sepatu Heels","Tas Tote","Jilbab","Cardigan"],
    "Makanan & Minuman": ["Kopi Sachet","Mie Instan","Snack Keripik","Beras Premium",
                          "Minyak Goreng","Susu UHT"],
    "Perawatan Diri"   : ["Shampo","Sabun Mandi","Pelembab Wajah","Sunscreen","Serum"],
    "Rumah Tangga"     : ["Panci","Wajan","Bantal","Selimut","Rak Serbaguna"],
    "Olahraga"         : ["Sepatu Lari","Raket Badminton","Matras Yoga","Dumbbell"],
    "Otomotif"         : ["Oli Mesin","Helm SNI","Sarung Tangan Motor","Wiper Mobil"],
}
PRICE_MAP = {
    "Elektronik"       : (150_000, 15_000_000),
    "Fashion Pria"     : (50_000,    800_000),
    "Fashion Wanita"   : (50_000,  1_200_000),
    "Makanan & Minuman": (5_000,     200_000),
    "Perawatan Diri"   : (15_000,    500_000),
    "Rumah Tangga"     : (20_000,    800_000),
    "Olahraga"         : (30_000,  1_500_000),
    "Otomotif"         : (15_000,  1_000_000),
}
MEMBER_TIERS   = ["Bronze", "Silver", "Gold", "Platinum"]
PAYMENT_METHODS = ["cash", "debit", "credit", "qris", "ovo", "gopay"]
CHANNELS       = ["in_store", "mobile_app", "web", "reseller"]
STATUSES       = ["completed", "completed", "completed", "completed", "cancelled", "pending"]


# ══════════════════════════════════════════════════════════════════════════════
#  16 RFM QUERIES — L1 TO L4
#  ISO-ENGINE: query identik untuk Neon dan Supabase (keduanya PostgreSQL)
#  Schema: tenant / member / product / transaction / transaction_detail
# ══════════════════════════════════════════════════════════════════════════════

QUERIES = {

    # ── L1: Single-table aggregation ─────────────────────────────────────────
    "Q1_monetary_per_member": {
        "level": "L1", "category": "single_aggregation",
        "sql": f"""
            SELECT
                member_id,
                COUNT(transaction_id)     AS total_transactions,
                SUM(total_amount)         AS total_monetary,
                AVG(total_amount)         AS avg_order_value,
                MIN(total_amount)         AS min_order,
                MAX(total_amount)         AS max_order
            FROM transaction
            WHERE status = 'completed'
            GROUP BY member_id
            ORDER BY total_monetary DESC
            LIMIT 100;
        """,
    },
    "Q2_frequency_per_member": {
        "level": "L1", "category": "single_aggregation",
        "sql": f"""
            SELECT
                member_id,
                COUNT(DISTINCT transaction_id)                              AS frequency,
                COUNT(DISTINCT DATE_TRUNC('month', transaction_date))       AS active_months,
                COUNT(DISTINCT DATE_TRUNC('month', transaction_date)) * 1.0
                    / NULLIF(COUNT(DISTINCT transaction_id), 0)            AS avg_trx_per_month
            FROM transaction
            WHERE status = 'completed'
            GROUP BY member_id
            HAVING COUNT(DISTINCT transaction_id) >= 1
            ORDER BY frequency DESC
            LIMIT 100;
        """,
    },
    "Q3_recency_per_member": {
        "level": "L1", "category": "single_aggregation",
        "sql": f"""
            SELECT
                member_id,
                MAX(transaction_date)                                          AS last_transaction_date,
                DATE '{REFERENCE_DATE}' - MAX(transaction_date)::DATE          AS recency_days,
                COUNT(transaction_id)                                          AS total_transactions
            FROM transaction
            WHERE status = 'completed'
            GROUP BY member_id
            ORDER BY recency_days ASC
            LIMIT 100;
        """,
    },
    "Q4_revenue_by_payment_channel": {
        "level": "L1", "category": "single_aggregation",
        "sql": """
            SELECT
                payment_method,
                channel,
                COUNT(transaction_id)     AS total_transactions,
                COUNT(DISTINCT member_id) AS unique_members,
                SUM(total_amount)         AS total_revenue,
                AVG(total_amount)         AS avg_order_value,
                SUM(discount_amount)      AS total_discount_given
            FROM transaction
            WHERE status = 'completed'
            GROUP BY payment_method, channel
            ORDER BY total_revenue DESC;
        """,
    },

    # ── L2: Multi-table JOIN + aggregation ───────────────────────────────────
    "Q5_revenue_per_member_tier": {
        "level": "L2", "category": "join",
        "sql": """
            SELECT
                m.tier,
                COUNT(DISTINCT t.member_id) AS unique_members,
                COUNT(t.transaction_id)     AS total_transactions,
                SUM(t.total_amount)         AS total_revenue,
                AVG(t.total_amount)         AS avg_order_value,
                SUM(t.discount_amount)      AS total_discount
            FROM transaction t
            JOIN member m ON t.member_id = m.member_id
            WHERE t.status = 'completed'
            GROUP BY m.tier
            ORDER BY total_revenue DESC;
        """,
    },
    "Q6_revenue_per_city_channel": {
        "level": "L2", "category": "join",
        "sql": """
            SELECT
                m.city,
                t.channel,
                COUNT(t.transaction_id)     AS total_transactions,
                COUNT(DISTINCT t.member_id) AS unique_members,
                SUM(t.total_amount)         AS total_revenue,
                AVG(t.total_amount)         AS avg_order_value
            FROM transaction t
            JOIN member m ON t.member_id = m.member_id
            WHERE t.status = 'completed'
            GROUP BY m.city, t.channel
            ORDER BY total_revenue DESC;
        """,
    },
    "Q7_product_category_revenue": {
        "level": "L2", "category": "join",
        "sql": """
            SELECT
                p.category,
                tn.tenant_type,
                SUM(td.subtotal)            AS category_revenue,
                COUNT(DISTINCT td.transaction_id) AS transaction_count,
                SUM(td.quantity)            AS total_units_sold,
                AVG(td.unit_price)          AS avg_unit_price
            FROM transaction_detail td
            JOIN product p    ON td.product_id     = p.product_id
            JOIN transaction t ON td.transaction_id = t.transaction_id
            JOIN tenant tn    ON t.tenant_id        = tn.tenant_id
            WHERE t.status = 'completed'
            GROUP BY p.category, tn.tenant_type
            ORDER BY category_revenue DESC;
        """,
    },
    "Q8_top_products_by_member_tier": {
        "level": "L2", "category": "join",
        "sql": """
            SELECT
                p.product_name,
                p.category,
                m.tier,
                SUM(td.quantity)                  AS total_sold,
                SUM(td.subtotal)                  AS total_revenue,
                COUNT(DISTINCT t.member_id)        AS unique_buyers,
                AVG(td.unit_price)                AS avg_selling_price
            FROM transaction_detail td
            JOIN product p      ON td.product_id     = p.product_id
            JOIN transaction t  ON td.transaction_id = t.transaction_id
            JOIN member m       ON t.member_id       = m.member_id
            WHERE t.status = 'completed'
            GROUP BY p.product_name, p.category, m.tier
            ORDER BY total_revenue DESC
            LIMIT 50;
        """,
    },

    # ── L3: Window functions ──────────────────────────────────────────────────
    "Q9_monthly_revenue_rank_per_tenant": {
        "level": "L3", "category": "window_function",
        "sql": """
            SELECT tenant_id, month, monthly_revenue,
                   RANK() OVER (PARTITION BY month ORDER BY monthly_revenue DESC) AS revenue_rank,
                   SUM(monthly_revenue) OVER (PARTITION BY month) AS total_month_revenue
            FROM (
                SELECT
                    t.tenant_id,
                    DATE_TRUNC('month', t.transaction_date) AS month,
                    SUM(t.total_amount) AS monthly_revenue
                FROM transaction t
                WHERE t.status = 'completed'
                GROUP BY t.tenant_id, DATE_TRUNC('month', t.transaction_date)
            ) sub
            ORDER BY month, revenue_rank;
        """,
    },
    "Q10_member_spend_trajectory": {
        "level": "L3", "category": "window_function",
        "sql": """
            SELECT member_id, month, monthly_spend,
                   LAG(monthly_spend, 1) OVER (PARTITION BY member_id ORDER BY month) AS prev_month_spend,
                   monthly_spend - LAG(monthly_spend, 1)
                       OVER (PARTITION BY member_id ORDER BY month)  AS spend_delta,
                   ROW_NUMBER() OVER (PARTITION BY member_id ORDER BY month) AS month_sequence
            FROM (
                SELECT
                    t.member_id,
                    DATE_TRUNC('month', t.transaction_date) AS month,
                    SUM(t.total_amount) AS monthly_spend
                FROM transaction t
                WHERE t.status = 'completed'
                GROUP BY t.member_id, DATE_TRUNC('month', t.transaction_date)
            ) sub
            ORDER BY member_id, month;
        """,
    },
    "Q11_cohort_revenue_lag": {
        "level": "L3", "category": "window_function",
        "sql": """
            SELECT tier, month, cohort_revenue,
                   LAG(cohort_revenue, 1) OVER (PARTITION BY tier ORDER BY month) AS prev_revenue,
                   LAG(cohort_revenue, 3) OVER (PARTITION BY tier ORDER BY month) AS revenue_3m_ago,
                   ROUND(
                       100.0 * (cohort_revenue - LAG(cohort_revenue, 1)
                           OVER (PARTITION BY tier ORDER BY month))
                       / NULLIF(LAG(cohort_revenue, 1)
                           OVER (PARTITION BY tier ORDER BY month), 0),
                   2) AS mom_growth_pct
            FROM (
                SELECT
                    m.tier,
                    DATE_TRUNC('month', t.transaction_date) AS month,
                    SUM(t.total_amount) AS cohort_revenue
                FROM transaction t
                JOIN member m ON t.member_id = m.member_id
                WHERE t.status = 'completed'
                GROUP BY m.tier, DATE_TRUNC('month', t.transaction_date)
            ) sub
            ORDER BY tier, month;
        """,
    },
    "Q12_cumulative_revenue_per_tenant": {
        "level": "L3", "category": "window_function",
        "sql": """
            SELECT tenant_id, month, monthly_revenue,
                   SUM(monthly_revenue) OVER (
                       PARTITION BY tenant_id
                       ORDER BY month
                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                   ) AS cumulative_revenue,
                   RANK() OVER (ORDER BY monthly_revenue DESC) AS global_rank
            FROM (
                SELECT
                    t.tenant_id,
                    DATE_TRUNC('month', t.transaction_date) AS month,
                    SUM(t.total_amount) AS monthly_revenue
                FROM transaction t
                WHERE t.status = 'completed'
                GROUP BY t.tenant_id, DATE_TRUNC('month', t.transaction_date)
            ) sub
            ORDER BY tenant_id, month;
        """,
    },

    # ── L4: Nested CTE — Full RFM Pipeline ───────────────────────────────────
    "Q13_rfm_base_scoring": {
        "level": "L4", "category": "nested_cte",
        "sql": f"""
            WITH rfm_base AS (
                SELECT
                    member_id,
                    DATE '{REFERENCE_DATE}' - MAX(transaction_date)::DATE AS recency_days,
                    COUNT(DISTINCT transaction_id)                         AS frequency,
                    SUM(total_amount)                                      AS monetary,
                    AVG(total_amount)                                      AS avg_order_value
                FROM transaction
                WHERE status = 'completed'
                GROUP BY member_id
            ),
            rfm_scores AS (
                SELECT *,
                    NTILE(5) OVER (ORDER BY recency_days DESC) AS r_score,
                    NTILE(5) OVER (ORDER BY frequency   ASC)  AS f_score,
                    NTILE(5) OVER (ORDER BY monetary    ASC)  AS m_score
                FROM rfm_base
            )
            SELECT member_id, recency_days, frequency, monetary, avg_order_value,
                   r_score, f_score, m_score,
                   (r_score + f_score + m_score) AS rfm_total
            FROM rfm_scores
            ORDER BY rfm_total DESC, monetary DESC;
        """,
    },
    "Q14_rfm_segment_labels": {
        "level": "L4", "category": "nested_cte",
        "sql": f"""
            WITH rfm_base AS (
                SELECT
                    member_id,
                    DATE '{REFERENCE_DATE}' - MAX(transaction_date)::DATE AS recency_days,
                    COUNT(DISTINCT transaction_id)                         AS frequency,
                    SUM(total_amount)                                      AS monetary
                FROM transaction
                WHERE status = 'completed'
                GROUP BY member_id
            ),
            rfm_scores AS (
                SELECT *,
                    NTILE(5) OVER (ORDER BY recency_days DESC) AS r_score,
                    NTILE(5) OVER (ORDER BY frequency   ASC)  AS f_score,
                    NTILE(5) OVER (ORDER BY monetary    ASC)  AS m_score
                FROM rfm_base
            ),
            rfm_labeled AS (
                SELECT *,
                    CASE
                        WHEN r_score >= 4 AND f_score >= 4 AND m_score >= 4 THEN 'Champions'
                        WHEN r_score >= 3 AND f_score >= 3                  THEN 'Loyal Customers'
                        WHEN r_score >= 4 AND f_score <= 2                  THEN 'Promising'
                        WHEN r_score <= 2 AND f_score >= 4 AND m_score >= 4 THEN 'At Risk'
                        WHEN r_score <= 2 AND f_score <= 2 AND m_score <= 2 THEN 'Lost'
                        ELSE 'Need Attention'
                    END AS segment
                FROM rfm_scores
            )
            SELECT segment,
                   COUNT(*)               AS member_count,
                   ROUND(AVG(monetary)::NUMERIC, 0)   AS avg_monetary,
                   ROUND(AVG(frequency)::NUMERIC, 1)  AS avg_frequency,
                   ROUND(AVG(recency_days)::NUMERIC, 1) AS avg_recency_days
            FROM rfm_labeled
            GROUP BY segment
            ORDER BY avg_monetary DESC;
        """,
    },
    "Q15_rfm_segment_city_tier": {
        "level": "L4", "category": "nested_cte",
        "sql": f"""
            WITH rfm_base AS (
                SELECT
                    t.member_id,
                    m.city,
                    m.tier,
                    m.gender,
                    DATE '{REFERENCE_DATE}' - MAX(t.transaction_date)::DATE AS recency_days,
                    COUNT(t.transaction_id)                                  AS frequency,
                    SUM(t.total_amount)                                      AS monetary
                FROM transaction t
                JOIN member m ON t.member_id = m.member_id
                WHERE t.status = 'completed'
                GROUP BY t.member_id, m.city, m.tier, m.gender
            ),
            rfm_scores AS (
                SELECT *,
                    NTILE(5) OVER (ORDER BY recency_days DESC) AS r_score,
                    NTILE(5) OVER (ORDER BY frequency   ASC)  AS f_score,
                    NTILE(5) OVER (ORDER BY monetary    ASC)  AS m_score
                FROM rfm_base
            ),
            rfm_labeled AS (
                SELECT *,
                    CASE
                        WHEN r_score >= 4 AND f_score >= 4 AND m_score >= 4 THEN 'Champions'
                        WHEN r_score >= 3 AND f_score >= 3                  THEN 'Loyal Customers'
                        WHEN r_score >= 4 AND f_score <= 2                  THEN 'Promising'
                        WHEN r_score <= 2 AND f_score >= 4 AND m_score >= 4 THEN 'At Risk'
                        WHEN r_score <= 2 AND f_score <= 2 AND m_score <= 2 THEN 'Lost'
                        ELSE 'Need Attention'
                    END AS segment
                FROM rfm_scores
            ),
            summary AS (
                SELECT city, tier, segment,
                    COUNT(*)                                      AS member_count,
                    ROUND(AVG(monetary)::NUMERIC, 0)              AS avg_monetary,
                    ROUND(AVG(frequency)::NUMERIC, 1)             AS avg_frequency,
                    ROUND(AVG(recency_days)::NUMERIC, 1)          AS avg_recency_days,
                    COUNT(*) FILTER (WHERE gender = 'F')          AS female_count
                FROM rfm_labeled
                GROUP BY city, tier, segment
            )
            SELECT *,
                ROUND(female_count * 100.0 / NULLIF(member_count, 0), 1) AS female_pct
            FROM summary
            ORDER BY city, tier, member_count DESC;
        """,
    },
    "Q16_full_rfm_pipeline": {
        "level": "L4", "category": "nested_cte",
        "sql": f"""
            WITH rfm_base AS (
                SELECT
                    t.member_id,
                    DATE '{REFERENCE_DATE}' - MAX(t.transaction_date)::DATE AS recency_days,
                    COUNT(DISTINCT t.transaction_id)                         AS frequency,
                    SUM(t.total_amount)                                      AS monetary,
                    AVG(t.total_amount)                                      AS avg_order_value,
                    MODE() WITHIN GROUP (ORDER BY t.payment_method)          AS fav_payment,
                    MODE() WITHIN GROUP (ORDER BY t.channel)                 AS fav_channel
                FROM transaction t
                WHERE t.status = 'completed'
                GROUP BY t.member_id
            ),
            category_affinity AS (
                SELECT
                    t.member_id,
                    p.category,
                    SUM(td.subtotal)  AS cat_spend,
                    ROW_NUMBER() OVER (PARTITION BY t.member_id
                                       ORDER BY SUM(td.subtotal) DESC) AS cat_rank
                FROM transaction_detail td
                JOIN transaction t ON td.transaction_id = t.transaction_id
                JOIN product p     ON td.product_id     = p.product_id
                WHERE t.status = 'completed'
                GROUP BY t.member_id, p.category
            ),
            top_category AS (
                SELECT member_id, category AS top_category
                FROM category_affinity
                WHERE cat_rank = 1
            ),
            rfm_scores AS (
                SELECT r.*,
                    NTILE(5) OVER (ORDER BY r.recency_days DESC) AS r_score,
                    NTILE(5) OVER (ORDER BY r.frequency   ASC)  AS f_score,
                    NTILE(5) OVER (ORDER BY r.monetary    ASC)  AS m_score
                FROM rfm_base r
            ),
            rfm_final AS (
                SELECT
                    rs.*,
                    tc.top_category,
                    m.city,
                    m.district,
                    m.tier,
                    m.age,
                    m.gender,
                    m.is_active,
                    CASE
                        WHEN rs.r_score >= 4 AND rs.f_score >= 4 AND rs.m_score >= 4 THEN 'Champions'
                        WHEN rs.r_score >= 3 AND rs.f_score >= 3                     THEN 'Loyal Customers'
                        WHEN rs.r_score >= 4 AND rs.f_score <= 2                     THEN 'Promising'
                        WHEN rs.r_score <= 2 AND rs.f_score >= 4 AND rs.m_score >= 4 THEN 'At Risk'
                        WHEN rs.r_score <= 2 AND rs.f_score >= 3                     THEN 'Cant Lose Them'
                        WHEN rs.r_score <= 2 AND rs.f_score <= 2 AND rs.m_score <= 2 THEN 'Lost'
                        ELSE 'Need Attention'
                    END AS segment,
                    (rs.r_score + rs.f_score + rs.m_score)                       AS rfm_total,
                    CONCAT(rs.r_score::TEXT, rs.f_score::TEXT, rs.m_score::TEXT) AS rfm_cell
                FROM rfm_scores rs
                JOIN top_category tc ON rs.member_id = tc.member_id
                JOIN member m        ON rs.member_id = m.member_id
            )
            SELECT
                segment, city, top_category,
                COUNT(*)                                            AS member_count,
                ROUND(AVG(recency_days)::NUMERIC, 1)               AS avg_recency_days,
                ROUND(AVG(frequency)::NUMERIC, 1)                  AS avg_frequency,
                ROUND(AVG(monetary)::NUMERIC, 0)                   AS avg_monetary,
                ROUND(AVG(avg_order_value)::NUMERIC, 0)            AS avg_order_value,
                ROUND(AVG(age)::NUMERIC, 1)                        AS avg_age,
                COUNT(*) FILTER (WHERE gender = 'F')               AS female_count,
                COUNT(*) FILTER (WHERE is_active = TRUE)           AS active_member_count,
                ROUND(
                    COUNT(*) FILTER (WHERE is_active = TRUE) * 100.0
                    / NULLIF(COUNT(*), 0), 1
                )                                                  AS active_member_pct
            FROM rfm_final
            GROUP BY segment, city, top_category
            ORDER BY segment, city, member_count DESC;
        """,
    },
}


# ══════════════════════════════════════════════════════════════════════════════
#  LOGGING
# ══════════════════════════════════════════════════════════════════════════════

def setup_logging(platform: str, existing_log: str = None) -> str:
    os.makedirs(LOG_DIR, exist_ok=True)
    log_path = existing_log or os.path.join(LOG_DIR, f"log_{platform}.log")

    logger = logging.getLogger()
    logger.setLevel(logging.DEBUG)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s  %(message)s", datefmt="%H:%M:%S")

    fh = logging.FileHandler(log_path, mode="a", encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(fmt)

    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.DEBUG)
    ch.setFormatter(fmt)

    logger.addHandler(fh)
    logger.addHandler(ch)
    return log_path


def banner(msg: str, char: str = "="):
    line = char * 68
    logging.info("")
    logging.info(line)
    logging.info(f"  {msg}")
    logging.info(line)


# ══════════════════════════════════════════════════════════════════════════════
#  DATABASE — SCHEMA
# ══════════════════════════════════════════════════════════════════════════════

SHARED_DDL = """
DROP TABLE IF EXISTS transaction_detail CASCADE;
DROP TABLE IF EXISTS transaction        CASCADE;
DROP TABLE IF EXISTS product            CASCADE;
DROP TABLE IF EXISTS member             CASCADE;
DROP TABLE IF EXISTS tenant             CASCADE;

CREATE TABLE tenant (
    tenant_id    VARCHAR(6)   PRIMARY KEY,
    tenant_name  VARCHAR(100) NOT NULL,
    tenant_type  VARCHAR(50),
    city         VARCHAR(50),
    district     VARCHAR(60),
    is_active    BOOLEAN      DEFAULT TRUE
);

CREATE TABLE member (
    member_id   VARCHAR(9)   PRIMARY KEY,
    tenant_id   VARCHAR(6)   NOT NULL REFERENCES tenant(tenant_id),
    member_name VARCHAR(100),
    city        VARCHAR(50),
    district    VARCHAR(60),
    age         INTEGER,
    gender      CHAR(1),
    join_date   DATE,
    is_active   BOOLEAN      DEFAULT TRUE,
    tier        VARCHAR(20),
    total_points INTEGER     DEFAULT 0
);

CREATE TABLE product (
    product_id   VARCHAR(8)   PRIMARY KEY,
    product_name VARCHAR(100) NOT NULL,
    category     VARCHAR(50),
    brand        VARCHAR(50),
    base_price   BIGINT,
    stock        INTEGER      DEFAULT 0,
    is_active    BOOLEAN      DEFAULT TRUE
);

CREATE TABLE transaction (
    transaction_id  VARCHAR(11)  PRIMARY KEY,
    tenant_id       VARCHAR(6)   NOT NULL REFERENCES tenant(tenant_id),
    member_id       VARCHAR(9)   NOT NULL REFERENCES member(member_id),
    transaction_date TIMESTAMP   NOT NULL,
    total_amount    BIGINT       NOT NULL,
    discount_amount BIGINT       DEFAULT 0,
    payment_method  VARCHAR(20),
    channel         VARCHAR(20),
    status          VARCHAR(15)  DEFAULT 'completed',
    is_weekend      BOOLEAN      DEFAULT FALSE
);

CREATE TABLE transaction_detail (
    detail_id       SERIAL       PRIMARY KEY,
    transaction_id  VARCHAR(11)  NOT NULL REFERENCES transaction(transaction_id),
    product_id      VARCHAR(8)   NOT NULL REFERENCES product(product_id),
    quantity        INTEGER      NOT NULL,
    unit_price      BIGINT       NOT NULL,
    subtotal        BIGINT       NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_trx_member   ON transaction(member_id);
CREATE INDEX IF NOT EXISTS idx_trx_tenant   ON transaction(tenant_id);
CREATE INDEX IF NOT EXISTS idx_trx_date     ON transaction(transaction_date);
CREATE INDEX IF NOT EXISTS idx_trx_status   ON transaction(status);
CREATE INDEX IF NOT EXISTS idx_detail_trx   ON transaction_detail(transaction_id);
CREATE INDEX IF NOT EXISTS idx_detail_prod  ON transaction_detail(product_id);
CREATE INDEX IF NOT EXISTS idx_member_tenant ON member(tenant_id);
"""


def get_conn(platform: str):
    dsn = NEON_DSN if platform == "neon" else SUPABASE_DSN
    conn = psycopg2.connect(dsn, connect_timeout=30)
    conn.autocommit = True
    return conn


def test_connection(platform: str) -> bool:
    logging.info(f"  Testing connection to {platform}...")
    try:
        conn = get_conn(platform)
        cur  = conn.cursor()
        cur.execute("SELECT version()")
        ver = cur.fetchone()[0]
        logging.info(f"  Connected: {ver[:70]}")
        cur.close(); conn.close()
        return True
    except Exception as e:
        logging.info(f"  FAILED: {e}")
        return False


def schema_ok(conn) -> bool:
    cur = conn.cursor()
    try:
        for tbl in ["tenant","member","product","transaction","transaction_detail"]:
            cur.execute(f"SELECT COUNT(*) FROM {tbl}")
            if cur.fetchone()[0] == 0:
                return False
        return True
    except Exception:
        return False
    finally:
        cur.close()


def create_schema(conn):
    cur = conn.cursor()
    cur.execute(SHARED_DDL)
    cur.close()
    logging.info("  Schema created with indexes.")


# ══════════════════════════════════════════════════════════════════════════════
#  DATA GENERATION (seed=42, deterministic, Jakarta context)
# ══════════════════════════════════════════════════════════════════════════════

def generate_and_insert(conn, sf: int):
    rng  = random.Random(42)
    n_tx = BASE_TRANSACTIONS * sf
    cur  = conn.cursor()

    logging.info(f"  Generating Jakarta retail data: SF{sf} ({n_tx:,} transactions, seed=42)...")

    # ── Tenants ──────────────────────────────────────────────────────────────
    cities    = list(JAKARTA_AREAS.keys())
    city_name = rng.choice(cities)
    tenants   = []
    for i in range(BASE_TENANTS):
        city = rng.choice(cities)
        dist = rng.choice(JAKARTA_AREAS[city])
        tenants.append((
            f"TN{i+1:04d}",
            TENANT_NAMES[i],
            rng.choice(TENANT_TYPES),
            city, dist, True
        ))
    psycopg2.extras.execute_batch(cur, """
        INSERT INTO tenant(tenant_id, tenant_name, tenant_type, city, district, is_active)
        VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
    """, tenants)
    logging.info(f"    Tenants: {len(tenants)}")

    # ── Members ───────────────────────────────────────────────────────────────
    logging.info(f"  Inserting {BASE_MEMBERS:,} members...")
    members = []
    for i in range(BASE_MEMBERS):
        city = rng.choice(cities)
        dist = rng.choice(JAKARTA_AREAS[city])
        fname = rng.choice(FIRST_NAMES)
        lname = rng.choice(LAST_NAMES)
        join  = date(2020,1,1) + timedelta(days=rng.randint(0, 1460))
        members.append((
            f"MB{i+1:07d}", f"TN{rng.randint(1,BASE_TENANTS):04d}",
            f"{fname} {lname}", city, dist,
            rng.randint(18, 65), rng.choice(["M","F"]),
            join, True,
            rng.choice(MEMBER_TIERS), rng.randint(0, 50000)
        ))
    psycopg2.extras.execute_batch(cur, """
        INSERT INTO member(member_id, tenant_id, member_name, city, district,
                           age, gender, join_date, is_active, tier, total_points)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
    """, members, page_size=5000)

    # ── Products ──────────────────────────────────────────────────────────────
    prod_cats = list(PRODUCT_CATEGORIES.keys())
    products  = []
    prod_prices = {}
    for i in range(BASE_PRODUCTS):
        cat   = prod_cats[i % len(prod_cats)]
        items = PRODUCT_CATEGORIES[cat]
        lo, hi = PRICE_MAP[cat]
        price = rng.randint(lo, hi)
        pid   = f"PR{i+1:06d}"
        products.append((
            pid, f"{rng.choice(items)} {i+1}", cat, f"Brand{rng.randint(1,20)}",
            price, rng.randint(0, 500), True
        ))
        prod_prices[pid] = price
    psycopg2.extras.execute_batch(cur, """
        INSERT INTO product(product_id, product_name, category, brand, base_price, stock, is_active)
        VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
    """, products)
    logging.info(f"  Products: {len(products)}")

    # ── Transactions + details ────────────────────────────────────────────────
    logging.info(f"  Inserting {n_tx:,} transactions (SF{sf})...")
    BATCH = 5000
    txns, dets = [], []
    base_date  = datetime(2022, 1, 1)

    for i in range(n_tx):
        mid   = f"MB{rng.randint(1, BASE_MEMBERS):07d}"
        tid   = f"TN{rng.randint(1, BASE_TENANTS):04d}"
        txdate = base_date + timedelta(
            days=rng.randint(0, 900),
            hours=rng.randint(9, 21),
            minutes=rng.randint(0, 59)
        )
        is_wk  = txdate.weekday() >= 5
        status = rng.choice(STATUSES)
        n_items = rng.randint(1, 5)
        txid   = f"TX{i+1:09d}"
        disc   = rng.randint(0, 50_000) if rng.random() < 0.3 else 0
        total  = 0

        for _ in range(n_items):
            pid   = products[rng.randint(0, BASE_PRODUCTS-1)][0]
            qty   = rng.randint(1, 4)
            price = prod_prices.get(pid, 50_000)
            # slight price variation (+/- 10%)
            sell  = int(price * rng.uniform(0.9, 1.1))
            sub   = qty * sell
            total += sub
            dets.append((txid, pid, qty, sell, sub))

        txns.append((txid, tid, mid, txdate, max(total - disc, 0),
                     disc, rng.choice(PAYMENT_METHODS),
                     rng.choice(CHANNELS), status, is_wk))

        if len(txns) >= BATCH:
            psycopg2.extras.execute_batch(cur, """
                INSERT INTO transaction(transaction_id, tenant_id, member_id, transaction_date,
                    total_amount, discount_amount, payment_method, channel, status, is_weekend)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
            """, txns)
            psycopg2.extras.execute_batch(cur, """
                INSERT INTO transaction_detail(transaction_id, product_id, quantity, unit_price, subtotal)
                VALUES (%s,%s,%s,%s,%s)
            """, dets)
            txns.clear(); dets.clear()
            logging.info(f"    ... {i+1:,}/{n_tx:,} transactions inserted")

    if txns:
        psycopg2.extras.execute_batch(cur, """
            INSERT INTO transaction(transaction_id, tenant_id, member_id, transaction_date,
                total_amount, discount_amount, payment_method, channel, status, is_weekend)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
        """, txns)
        psycopg2.extras.execute_batch(cur, """
            INSERT INTO transaction_detail(transaction_id, product_id, quantity, unit_price, subtotal)
            VALUES (%s,%s,%s,%s,%s)
        """, dets)

    cur.close()
    logging.info(f"  Data generation complete: SF{sf}")


def verify_data(conn, sf: int) -> bool:
    cur = conn.cursor()
    all_ok = True
    for tbl in ["tenant","member","product","transaction","transaction_detail"]:
        try:
            cur.execute(f"SELECT COUNT(*) FROM {tbl}")
            cnt = cur.fetchone()[0]
            status = "OK" if cnt > 0 else "FAIL"
            logging.info(f"    [{status}] {tbl:25s} {cnt:>12,} rows")
            if cnt == 0: all_ok = False
        except Exception as e:
            logging.info(f"    [FAIL] {tbl:25s} {e}")
            all_ok = False
    cur.close()
    return all_ok


# ══════════════════════════════════════════════════════════════════════════════
#  CSV HELPERS
# ══════════════════════════════════════════════════════════════════════════════

CSV_COLUMNS = [
    "platform","query_name","query_level","category","scale_factor",
    "run_number","exec_time_ms","p95_time_ms","cv_pct","rows_returned",
    "cost_usd_estimate","coldstart_flag","timestamp"
]

EXCEPTION_COLUMNS = [
    "exception_id","platform","query_name","scale_factor","run_number",
    "latency_ms","median_ms","ratio","reason","timestamp"
]


def write_csv_header(filepath: str, columns: list):
    os.makedirs(os.path.dirname(filepath) or ".", exist_ok=True)
    if not os.path.exists(filepath):
        with open(filepath, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(columns)


def safe_append_csv(filepath: str, rows: list):
    for attempt in range(1, 6):
        try:
            with open(filepath, "a", newline="", encoding="utf-8") as f:
                csv.writer(f).writerows(rows)
            return
        except PermissionError:
            if attempt < 5:
                logging.info(f"  [!] CSV locked. Retry {attempt}/5 in 3s...")
                time.sleep(3)
            else:
                raise


def count_existing_runs(filepath: str, query_name: str, sf: int) -> int:
    if not os.path.exists(filepath): return 0
    count = 0
    with open(filepath, "r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row.get("coldstart_flag") == "EXCLUDED": continue
            try:
                if row["query_name"] == query_name and int(row["scale_factor"]) == sf:
                    count += 1
            except (KeyError, ValueError):
                continue
    return count


def load_completed(filepath: str, n_runs: int) -> set:
    completed = set()
    if not os.path.exists(filepath): return completed
    counts = {}
    with open(filepath, "r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row.get("coldstart_flag") == "EXCLUDED": continue
            try:
                key = (row["query_name"], int(row["scale_factor"]))
                counts[key] = counts.get(key, 0) + 1
            except (KeyError, ValueError):
                continue
    for key, cnt in counts.items():
        if cnt >= n_runs:
            completed.add(key)
    return completed


def sf_fully_done(completed: set, sf: int) -> bool:
    return all((qname, sf) in completed for qname in QUERIES)


# ══════════════════════════════════════════════════════════════════════════════
#  COLD-START DETECTION
# ══════════════════════════════════════════════════════════════════════════════

def detect_coldstart(elapsed_ms: float, times_so_far: list,
                     multiplier: float = COLDSTART_MUL) -> bool:
    """
    Deteksi apakah suatu run adalah cold-start event.

    Blueprint definition:
      • Butuh minimal 3 sample sebelumnya untuk kalkulasi median yang valid.
      • Flag TRUE jika: elapsed_ms > multiplier × median AND elapsed_ms > 1000ms.

    Args:
        elapsed_ms    : Latency run saat ini (milidetik).
        times_so_far  : List latency valid yang sudah dikumpulkan sebelumnya.
        multiplier    : Threshold multiplier terhadap median (default: COLDSTART_MUL = 3.0×).

    Returns:
        True  → run ini adalah cold-start, harus di-exclude & diganti.
        False → run normal.
    """
    if len(times_so_far) < 3:
        return False
    median = sorted(times_so_far)[len(times_so_far) // 2]
    return elapsed_ms > multiplier * median and elapsed_ms > 1000


def is_coldstart(elapsed_ms: float, times_so_far: list) -> bool:
    """Alias backward-compatible — memanggil detect_coldstart()."""
    return detect_coldstart(elapsed_ms, times_so_far)


def log_exception(exc_csv: str, platform: str, query_name: str, sf: int,
                   run_num: int, elapsed_ms: float, median_ms: float, reason: str):
    ratio  = round(elapsed_ms / median_ms, 2) if median_ms > 0 else 0
    exc_id = f"E-{platform[:3].upper()}-{query_name[:8]}-SF{sf}-R{run_num}"
    safe_append_csv(exc_csv, [[
        exc_id, platform, query_name, sf, run_num,
        round(elapsed_ms,3), round(median_ms,3), ratio, reason,
        datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ]])


# ══════════════════════════════════════════════════════════════════════════════
#  BENCHMARK CORE
# ══════════════════════════════════════════════════════════════════════════════

def run_single_query(conn, sql: str) -> tuple:
    """Eksekusi satu query, return (elapsed_ms, rows_returned)."""
    cur = conn.cursor()
    t0  = time.perf_counter()
    cur.execute(sql)
    rows = cur.fetchall()
    elapsed = (time.perf_counter() - t0) * 1000
    cur.close()
    return elapsed, len(rows)


def run_query_block(conn, platform: str, query_name: str, query_info: dict,
                    remaining: int, start_run: int, skip_warmup: bool,
                    sf: int, exc_csv: str) -> dict:
    sql   = query_info["sql"]
    times = []
    rows_ret = 0
    coldstart_count = 0

    # Warmup
    if not skip_warmup:
        for w in range(WARMUP_RUNS):
            logging.info(f"      Warm-up {w+1}/{WARMUP_RUNS}...")
            run_single_query(conn, sql)
        logging.info("      Warm-up done.")
    else:
        logging.info("      Warm-up skipped (resume mode)")

    run_num = start_run
    attempts = 0
    max_attempts = remaining + 25

    while len(times) < remaining and attempts < max_attempts:
        attempts += 1
        elapsed, rows = run_single_query(conn, sql)

        if is_coldstart(elapsed, times):
            coldstart_count += 1
            med = sorted(times)[len(times)//2] if times else 0
            log_exception(exc_csv, platform, query_name, sf, run_num,
                          elapsed, med, f"latency {elapsed:.0f}ms > {COLDSTART_MUL}× median {med:.0f}ms")
            logging.info(f"      [COLD-START] Run {run_num}: {elapsed:.1f}ms — excluded, replacing...")
            time.sleep(COOLING_SEC)
            continue

        times.append(elapsed)
        rows_ret = rows
        logging.info(f"      Run {run_num:02d}/{start_run+remaining-1}: {elapsed:.2f}ms  rows={rows}")
        run_num += 1
        if len(times) < remaining:
            time.sleep(COOLING_SEC)

    if not times:
        raise RuntimeError(f"No valid runs collected for {query_name}")

    mean  = sum(times) / len(times)
    std   = (sum((t - mean)**2 for t in times) / len(times)) ** 0.5
    p95   = sorted(times)[int(0.95 * len(times))]
    cv    = (std / mean * 100) if mean > 0 else 0

    return {"times": times, "mean": mean, "std": std,
            "min": min(times), "max": max(times),
            "p95": p95, "cv": cv, "coldstart_count": coldstart_count,
            "rows": rows_ret}


def append_rows(filepath: str, platform: str, query_name: str,
                query_info: dict, sf: int, result: dict, start_run: int):
    compute_rate = NEON_COMPUTE_RATE if platform == "neon" else SUPABASE_COMPUTE_RATE
    rows = []
    for i, t in enumerate(result["times"], start=start_run):
        cost = round((t / 1000) * compute_rate, 8)
        rows.append([
            platform, query_name, query_info["level"], query_info["category"],
            sf, i,
            round(t, 4),
            round(result["p95"], 4),
            round(result["cv"], 4),
            result["rows"],
            cost,
            "OK",
            datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        ])
    safe_append_csv(filepath, rows)


def benchmark_sf(conn, platform: str, sf: int, completed: set,
                 n_runs: int, out_csv: str, exc_csv: str) -> int:
    logging.info(f"  Benchmarking {len(QUERIES)} queries × {n_runs} runs (SF{sf})...")
    done = 0

    for q_num, (qname, qinfo) in enumerate(QUERIES.items(), start=1):
        key = (qname, sf)
        if key in completed:
            logging.info(f"  [{q_num:02d}/{len(QUERIES)}] {qname} — SKIP (already done)")
            continue

        existing    = count_existing_runs(out_csv, qname, sf)
        remaining   = n_runs - existing
        skip_warmup = existing > 0

        if existing > 0:
            logging.info(f"  [{q_num:02d}/{len(QUERIES)}] {qname} [{qinfo['level']}] — RESUME from run {existing+1}")
        else:
            logging.info(f"  [{q_num:02d}/{len(QUERIES)}] {qname} [{qinfo['level']}] [{qinfo['category']}]")

        try:
            result = run_query_block(conn, platform, qname, qinfo,
                                     remaining, existing+1, skip_warmup,
                                     sf, exc_csv)
            append_rows(out_csv, platform, qname, qinfo, sf, result, existing+1)
            completed.add(key)
            done += 1
            logging.info(
                f"      DONE  MEAN={result['mean']:.2f}ms  P95={result['p95']:.2f}ms"
                f"  CV={result['cv']:.1f}%  COLDSTART={result['coldstart_count']}\n"
            )

        except Exception as e:
            logging.info(f"      ERROR: {e}")
            try: conn.close()
            except: pass
            try:
                conn = get_conn(platform)
                logging.info("      Reconnected.")
            except Exception as e2:
                logging.info(f"      Reconnect FAILED: {e2}")
                break

    return done


def print_progress(completed: set, scale_factors: list, platform: str):
    logging.info(f"\n  {'─'*60}")
    logging.info(f"  PROGRESS — {platform.upper()}")
    logging.info(f"  {'─'*60}")
    for sf in scale_factors:
        done  = sum(1 for q in QUERIES if (q, sf) in completed)
        total = len(QUERIES)
        bar   = "█" * int(done/total*24) + "░" * (24-int(done/total*24))
        stat  = "DONE" if done == total else f"{done}/{total}"
        logging.info(f"  SF{sf:2d}  [{bar}]  {stat}")
    td = sum(1 for q in QUERIES for sf in scale_factors if (q, sf) in completed)
    ta = len(QUERIES) * len(scale_factors)
    logging.info(f"  {'─'*60}")
    logging.info(f"  Total: {td}/{ta} queries complete\n")


# ══════════════════════════════════════════════════════════════════════════════
#  STATISTICAL ANALYSIS & GRAPHS (--analyze mode)
# ══════════════════════════════════════════════════════════════════════════════

def run_analysis(neon_csv: str, supa_csv: str):
    if not HAS_ANALYSIS_DEPS:
        print("❌ pandas / scipy / matplotlib tidak terinstall.")
        print("   pip install pandas scipy matplotlib")
        sys.exit(1)

    os.makedirs(FIGURES_DIR, exist_ok=True)

    # Load
    neon = pd.read_csv(neon_csv)
    supa = pd.read_csv(supa_csv)
    neon = neon[neon["coldstart_flag"] != "EXCLUDED"]
    supa = supa[supa["coldstart_flag"] != "EXCLUDED"]

    combined = pd.concat([neon, supa], ignore_index=True)
    print(f"  Loaded: {len(neon)} Neon rows, {len(supa)} Supabase rows")

    # ── Per-query statistics ──────────────────────────────────────────────────
    def bootstrap_ci(data, n_boot=2000, ci=0.95):
        if len(data) < 2: return data[0], data[0]
        means = [statistics.mean(random.choices(data, k=len(data))) for _ in range(n_boot)]
        means.sort()
        lo = means[int((1-ci)/2*n_boot)]
        hi = means[int((1+ci)/2*n_boot)]
        return lo, hi

    rows = []
    queries = combined["query_name"].unique()
    scale_factors = sorted(combined["scale_factor"].unique())

    for qname in sorted(queries):
        for sf in scale_factors:
            nd = neon[(neon["query_name"]==qname) & (neon["scale_factor"]==sf)]["exec_time_ms"].dropna().tolist()
            sd = supa[(supa["query_name"]==qname) & (supa["scale_factor"]==sf)]["exec_time_ms"].dropna().tolist()

            if not nd or not sd: continue

            # Wilcoxon signed-rank (paired, same n)
            min_n = min(len(nd), len(sd))
            nd_s, sd_s = nd[:min_n], sd[:min_n]
            try:
                w_stat, p_val = scipy_stats.wilcoxon(nd_s, sd_s)
            except Exception:
                w_stat, p_val = None, None

            # Bonferroni correction (16 queries × 3 SF)
            n_tests = len(queries) * len(scale_factors)
            adj_alpha = 0.05 / n_tests
            sig = "Yes" if p_val is not None and p_val < adj_alpha else "No"

            # Effect size: rank-biserial correlation
            try:
                r_effect = abs(1 - 2*w_stat / (min_n*(min_n+1)/2)) if w_stat is not None else None
            except:
                r_effect = None

            nci_lo, nci_hi = bootstrap_ci(nd)
            sci_lo, sci_hi = bootstrap_ci(sd)

            faster = "Neon" if statistics.mean(nd) < statistics.mean(sd) else "Supabase"
            speedup = statistics.mean(sd) / statistics.mean(nd) if statistics.mean(nd) > 0 else None

            level = combined[combined["query_name"]==qname]["query_level"].iloc[0]
            rows.append({
                "query_name"   : qname,
                "level"        : level,
                "scale_factor" : sf,
                "neon_mean_ms" : round(statistics.mean(nd), 3),
                "neon_median_ms": round(statistics.median(nd), 3),
                "neon_std_ms"  : round(statistics.stdev(nd) if len(nd)>1 else 0, 3),
                "neon_p95_ms"  : round(sorted(nd)[int(0.95*len(nd))], 3),
                "neon_cv_pct"  : round(statistics.stdev(nd)/statistics.mean(nd)*100 if len(nd)>1 and statistics.mean(nd)>0 else 0, 1),
                "neon_ci95_lo" : round(nci_lo, 3),
                "neon_ci95_hi" : round(nci_hi, 3),
                "supa_mean_ms" : round(statistics.mean(sd), 3),
                "supa_median_ms": round(statistics.median(sd), 3),
                "supa_std_ms"  : round(statistics.stdev(sd) if len(sd)>1 else 0, 3),
                "supa_p95_ms"  : round(sorted(sd)[int(0.95*len(sd))], 3),
                "supa_cv_pct"  : round(statistics.stdev(sd)/statistics.mean(sd)*100 if len(sd)>1 and statistics.mean(sd)>0 else 0, 1),
                "supa_ci95_lo" : round(sci_lo, 3),
                "supa_ci95_hi" : round(sci_hi, 3),
                "wilcoxon_w"   : round(w_stat, 3) if w_stat is not None else None,
                "p_value"      : round(p_val, 6) if p_val is not None else None,
                "adj_alpha"    : round(adj_alpha, 6),
                "significant"  : sig,
                "effect_size_r": round(r_effect, 3) if r_effect is not None else None,
                "faster"       : faster,
                "speedup_ratio": round(speedup, 3) if speedup else None,
            })

    df_stats = pd.DataFrame(rows)
    paper_csv = os.path.join(RESULTS_DIR, "paper_table.csv")
    df_stats.to_csv(paper_csv, index=False)
    print(f"  Paper table saved: {paper_csv}")

    # ── Scalability index ─────────────────────────────────────────────────────
    if 1 in scale_factors and 10 in scale_factors:
        si_rows = []
        for qname in sorted(queries):
            n_sf1  = neon[(neon["query_name"]==qname) & (neon["scale_factor"]==1)]["exec_time_ms"].mean()
            n_sf10 = neon[(neon["query_name"]==qname) & (neon["scale_factor"]==10)]["exec_time_ms"].mean()
            s_sf1  = supa[(supa["query_name"]==qname) & (supa["scale_factor"]==1)]["exec_time_ms"].mean()
            s_sf10 = supa[(supa["query_name"]==qname) & (supa["scale_factor"]==10)]["exec_time_ms"].mean()
            if pd.notna(n_sf1) and pd.notna(n_sf10) and n_sf1 > 0:
                si_rows.append({"query_name": qname,
                                 "neon_si": round(n_sf10/n_sf1, 2),
                                 "supa_si": round(s_sf10/s_sf1, 2) if s_sf1>0 else None})
        df_si = pd.DataFrame(si_rows)
        si_csv = os.path.join(RESULTS_DIR, "scalability_index.csv")
        df_si.to_csv(si_csv, index=False)
        print(f"  Scalability index saved: {si_csv}")

    # ── GRAFIK ────────────────────────────────────────────────────────────────
    NEON_COLOR = "#1f77b4"
    SUPA_COLOR = "#ff7f0e"

    # Fig 1: Latency heatmap (mean ms per query per SF) — Neon
    pivot = df_stats.pivot_table(index="query_name", columns="scale_factor", values="neon_mean_ms")
    fig, ax = plt.subplots(figsize=(10, 8))
    im = ax.imshow(pivot.values, aspect="auto", cmap="YlOrRd")
    ax.set_xticks(range(len(pivot.columns)))
    ax.set_xticklabels([f"SF{s}" for s in pivot.columns])
    ax.set_yticks(range(len(pivot.index)))
    ax.set_yticklabels(pivot.index, fontsize=8)
    ax.set_title("Neon: Mean Latency Heatmap (ms) by Query × Scale Factor", fontsize=12)
    plt.colorbar(im, ax=ax, label="Mean Latency (ms)")
    plt.tight_layout()
    plt.savefig(os.path.join(FIGURES_DIR, "fig1_neon_latency_heatmap.png"), dpi=150)
    plt.close()
    print("  fig1_neon_latency_heatmap.png saved")

    # Fig 2: Boxplot latency per complexity level
    fig, axes = plt.subplots(1, 2, figsize=(14, 6), sharey=False)
    for idx, (plat, df_p, color) in enumerate([("Neon", neon, NEON_COLOR), ("Supabase", supa, SUPA_COLOR)]):
        ax = axes[idx]
        levels = sorted(df_p["query_level"].unique())
        data   = [df_p[df_p["query_level"]==lv]["exec_time_ms"].dropna().tolist() for lv in levels]
        bp = ax.boxplot(data, labels=levels, patch_artist=True,
                        boxprops=dict(facecolor=color, alpha=0.6))
        ax.set_title(f"{plat}: Latency Distribution by Complexity Level", fontsize=11)
        ax.set_xlabel("Complexity Level")
        ax.set_ylabel("Execution Time (ms)")
        ax.set_yscale("log")
    plt.tight_layout()
    plt.savefig(os.path.join(FIGURES_DIR, "fig2_boxplot_by_level.png"), dpi=150)
    plt.close()
    print("  fig2_boxplot_by_level.png saved")

    # Fig 3: Mean latency comparison per query (SF1)
    df1 = df_stats[df_stats["scale_factor"]==1].sort_values("query_name")
    if not df1.empty:
        fig, ax = plt.subplots(figsize=(14, 6))
        x = range(len(df1))
        ax.bar([i-0.2 for i in x], df1["neon_mean_ms"], width=0.4,
               label="Neon", color=NEON_COLOR, alpha=0.8)
        ax.bar([i+0.2 for i in x], df1["supa_mean_ms"], width=0.4,
               label="Supabase", color=SUPA_COLOR, alpha=0.8)
        ax.set_xticks(list(x))
        ax.set_xticklabels(df1["query_name"].str.replace("_"," ", regex=False),
                           rotation=45, ha="right", fontsize=7)
        ax.set_ylabel("Mean Latency (ms)")
        ax.set_title("Neon vs Supabase: Mean Latency per Query (SF1)", fontsize=12)
        ax.legend()
        plt.tight_layout()
        plt.savefig(os.path.join(FIGURES_DIR, "fig3_latency_comparison_sf1.png"), dpi=150)
        plt.close()
        print("  fig3_latency_comparison_sf1.png saved")

    # Fig 4: Scalability (mean latency by SF per level)
    fig, axes = plt.subplots(2, 2, figsize=(14, 10))
    levels = ["L1","L2","L3","L4"]
    for idx, lv in enumerate(levels):
        ax = axes[idx//2][idx%2]
        n_data = neon[neon["query_level"]==lv].groupby("scale_factor")["exec_time_ms"].mean()
        s_data = supa[supa["query_level"]==lv].groupby("scale_factor")["exec_time_ms"].mean()
        ax.plot(n_data.index, n_data.values, "o-", color=NEON_COLOR, label="Neon", linewidth=2)
        ax.plot(s_data.index, s_data.values, "s--", color=SUPA_COLOR, label="Supabase", linewidth=2)
        ax.set_title(f"{lv} — Scalability (Mean Latency vs SF)", fontsize=11)
        ax.set_xlabel("Scale Factor")
        ax.set_ylabel("Mean Latency (ms)")
        ax.legend()
        ax.grid(True, alpha=0.3)
    plt.suptitle("Latency Scalability: Neon vs Supabase by Complexity Level", fontsize=13, y=1.01)
    plt.tight_layout()
    plt.savefig(os.path.join(FIGURES_DIR, "fig4_scalability_by_level.png"), dpi=150, bbox_inches="tight")
    plt.close()
    print("  fig4_scalability_by_level.png saved")

    # Fig 5: p-value & effect size significance plot
    df_s1 = df_stats[df_stats["scale_factor"]==1].dropna(subset=["p_value","effect_size_r"])
    if not df_s1.empty:
        fig, ax = plt.subplots(figsize=(12, 5))
        x = range(len(df_s1))
        ax.bar(x, df_s1["effect_size_r"], color=[NEON_COLOR if r=="Neon" else SUPA_COLOR
               for r in df_s1["faster"]], alpha=0.7, label="Effect Size (r)")
        ax.axhline(0.5, linestyle="--", color="red", label="r=0.5 (Large effect)")
        adj_a = df_s1["adj_alpha"].iloc[0] if len(df_s1) > 0 else 0.003
        sig_mask = df_s1["p_value"] < adj_a
        ax.scatter([i for i,s in zip(x, sig_mask) if s],
                   [df_s1["effect_size_r"].iloc[i] + 0.02 for i,s in enumerate(sig_mask) if s],
                   marker="*", color="black", s=60, label="Significant (Bonferroni)")
        ax.set_xticks(list(x))
        ax.set_xticklabels(df_s1["query_name"].str.replace("_"," ", regex=False),
                           rotation=45, ha="right", fontsize=7)
        ax.set_ylabel("Effect Size (rank-biserial r)")
        ax.set_title("Statistical Significance & Effect Size per Query (SF1)", fontsize=12)
        ax.legend()
        plt.tight_layout()
        plt.savefig(os.path.join(FIGURES_DIR, "fig5_significance_effect_size.png"), dpi=150)
        plt.close()
        print("  fig5_significance_effect_size.png saved")

    print(f"\n  Analysis complete!")
    print(f"  Paper table : {paper_csv}")
    print(f"  Figures     : {FIGURES_DIR}/")


# ══════════════════════════════════════════════════════════════════════════════
#  ARGPARSE
# ══════════════════════════════════════════════════════════════════════════════

def parse_args():
    p = argparse.ArgumentParser(
        description="Naura Benchmark FINAL — Neon vs Supabase RFM Jakarta",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python naura_benchmark_FINAL.py --platform neon --sf 1 5 10
  python naura_benchmark_FINAL.py --platform supabase --sf 1 5 10
  python naura_benchmark_FINAL.py --analyze
  python naura_benchmark_FINAL.py --analyze --input results/neon_results.csv results/supabase_results.csv
        """
    )
    p.add_argument("--platform", choices=["neon","supabase"],
                   help="Platform yang di-benchmark")
    p.add_argument("--sf", nargs="+", type=int, choices=[1,5,10,20],
                   default=[1,5,10,20], metavar="N",
                   help="Scale factors (default: 1 5 10 20)")
    p.add_argument("--n", type=int, default=None, metavar="RUNS",
                   help=f"Target runs per query (default: {N_RUNS})")
    p.add_argument("--no-drop", action="store_true",
                   help="Jangan drop tabel setelah benchmark (untuk debugging)")
    p.add_argument("--log-file", type=str, default=None,
                   help="Append ke log file lama (untuk resume sesi)")
    p.add_argument("--analyze", action="store_true",
                   help="Jalankan analisis statistik & buat grafik")
    p.add_argument("--input", nargs=2, metavar=("NEON_CSV","SUPA_CSV"),
                   help="File CSV untuk --analyze (default: results/neon_results.csv results/supabase_results.csv)")
    return p.parse_args()


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    args = parse_args()

    # ── Mode: analyze ──────────────────────────────────────────────────────────
    if args.analyze:
        neon_f = args.input[0] if args.input else os.path.join(RESULTS_DIR, "neon_results.csv")
        supa_f = args.input[1] if args.input else os.path.join(RESULTS_DIR, "supabase_results.csv")
        print(f"\n  Analysis mode")
        print(f"  Neon CSV     : {neon_f}")
        print(f"  Supabase CSV : {supa_f}")
        run_analysis(neon_f, supa_f)
        sys.exit(0)

    # ── Mode: benchmark ───────────────────────────────────────────────────────
    if not args.platform:
        print("❌ Harus specify --platform atau --analyze")
        sys.exit(1)

    platform      = args.platform
    scale_factors = sorted(set(args.sf))
    keep_db       = args.no_drop
    n_runs        = args.n if args.n is not None else N_RUNS

    os.makedirs(RESULTS_DIR, exist_ok=True)
    log_path = setup_logging(platform, args.log_file)

    out_csv = os.path.join(RESULTS_DIR, f"{platform}_results.csv")
    exc_csv = os.path.join(RESULTS_DIR, "exception_catalog.csv")

    banner(f"Naura Benchmark FINAL — {platform.upper()} — RFM Jakarta")
    logging.info(f"  Platform       : {platform}")
    logging.info(f"  Scale factors  : {scale_factors}")
    logging.info(f"  Runs per query : {n_runs}")
    logging.info(f"  Warmup runs    : {WARMUP_RUNS} (discarded)")
    logging.info(f"  Cooling        : {COOLING_SEC}s between runs")
    logging.info(f"  Cold-start thr : {COLDSTART_MUL}× median")
    logging.info(f"  Output CSV     : {out_csv}")
    logging.info(f"  Exception CSV  : {exc_csv}")
    logging.info(f"  Log file       : {log_path}")
    logging.info(f"  Resume mode    : otomatis dari run N+1")

    # Validate connection string
    dsn_check = NEON_DSN if platform == "neon" else SUPABASE_DSN
    if not dsn_check or len(dsn_check) < 20:
        logging.info(f"\n  [ERROR] Connection string untuk '{platform}' tidak di-set.")
        if platform == "neon":
            logging.info("  Set: export NEON_DSN='postgresql://user:pass@host/db?sslmode=require'")
        else:
            logging.info("  Set: export SUPABASE_DSN='postgresql://user:pass@host:6543/postgres'")
            logging.info("  ⚠️  Gunakan Transaction Pooler (port 6543 / PgBouncer) sesuai blueprint!")
        sys.exit(1)

    if not test_connection(platform):
        sys.exit(1)

    write_csv_header(out_csv, CSV_COLUMNS)
    write_csv_header(exc_csv, EXCEPTION_COLUMNS)

    completed = load_completed(out_csv, n_runs)
    if completed:
        already = sum(1 for q in QUERIES for sf in scale_factors if (q, sf) in completed)
        logging.info(f"  Resume mode: {already} queries already complete.")

    print_progress(completed, scale_factors, platform)

    grand_start = time.perf_counter()
    grand_done  = 0

    for sf in scale_factors:
        if sf_fully_done(completed, sf):
            logging.info(f"  SF{sf} already complete — skipping.")
            continue

        banner(f"SCALE FACTOR {sf}  (~{SF_SIZE_MB.get(sf,0)} MB)", char="-")
        gc.collect()

        try:
            conn = get_conn(platform)
        except Exception as e:
            logging.info(f"  [ERROR] Cannot connect: {e}")
            continue

        # Phase 1: Schema
        logging.info(f"  Phase 1: Schema setup SF{sf}...")
        if schema_ok(conn):
            logging.info("  Schema exists and has data — skipping generation.")
        else:
            create_schema(conn)
            generate_and_insert(conn, sf)

        # Phase 2: Verify
        logging.info(f"  Phase 2: Verifying data SF{sf}...")
        if not verify_data(conn, sf):
            logging.info(f"  [ERROR] Verification failed — skipping SF{sf}.")
            conn.close(); continue

        # Phase 3: Benchmark
        logging.info(f"  Phase 3: Running benchmark...")
        done_count = benchmark_sf(conn, platform, sf, completed, n_runs, out_csv, exc_csv)
        grand_done += done_count

        # Phase 4: Cleanup
        if sf_fully_done(completed, sf) and not keep_db:
            cur = conn.cursor()
            cur.execute("""
                DROP TABLE IF EXISTS transaction_detail, transaction, product, member, tenant CASCADE
            """)
            cur.close()
            logging.info(f"  SF{sf}: Tables dropped.")
        elif keep_db:
            logging.info("  --no-drop active, tables retained.")
        else:
            missing = sum(1 for q in QUERIES if (q, sf) not in completed)
            logging.info(f"  [WARN] SF{sf}: {missing} queries incomplete — tables NOT dropped.")
            logging.info(f"         Re-run the same command to resume.")

        conn.close()
        print_progress(completed, scale_factors, platform)

        idx = scale_factors.index(sf)
        if idx < len(scale_factors) - 1:
            next_sf = scale_factors[idx+1]
            if not sf_fully_done(completed, next_sf):
                logging.info(f"  Waiting 10s before SF{next_sf}...")
                time.sleep(10)

    grand_elapsed = time.perf_counter() - grand_start

    banner("BENCHMARK COMPLETE!")
    logging.info(f"  Platform           : {platform.upper()}")
    logging.info(f"  Queries completed  : {grand_done}")
    logging.info(f"  Elapsed            : {grand_elapsed/3600:.2f} hours ({grand_elapsed/60:.1f} min)")
    logging.info(f"  Output CSV         : {out_csv}")
    logging.info(f"  Exception catalog  : {exc_csv}")
    other = "supabase" if platform == "neon" else "neon"
    logging.info(f"\n  Next steps:")
    logging.info(f"  1. Jalankan platform lain:")
    logging.info(f"     python naura_benchmark_FINAL.py --platform {other} --sf {' '.join(str(s) for s in scale_factors)}")
    logging.info(f"  2. Setelah keduanya selesai, jalankan analisis:")
    logging.info(f"     python naura_benchmark_FINAL.py --analyze")
    logging.info("=" * 68 + "\n")
