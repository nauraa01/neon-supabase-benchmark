# Neon vs Supabase — Scale-Factor RFM Retail Benchmark

> **Research Paper:** *Architectural Trade-offs in Serverless PostgreSQL: A Scale-Factor Benchmark of Neon versus Supabase for Multi-Tenant Retail RFM Analytics in Jakarta SMEs*
>
> **Author:** Naura — Department of Information Technology, PRADITA University, Jakarta, Indonesia

---

## 📋 Overview

This repository contains all benchmark scripts, raw data, processed results, and figures supporting the paper above. The study compares two serverless PostgreSQL platforms — **Neon** and **Supabase** — using a synthetic multi-tenant retail dataset modeled after Jakarta's mall-based SME ecosystem.

**Total measured executions:** 2,880 runs (16 queries × 3 scale factors × 30 runs × 2 platforms)

---

## 🗂️ Repository Structure

```
neon-supabase-benchmark/
│
├── README.md                          ← this file
├── naura_benchmark_FINAL.py           ← main benchmark + analysis script
│
├── data/
│   ├── raw/
│   │   ├── neon_results.csv           ← raw benchmark data Neon (2880 rows)
│   │   ├── supabase_results.csv       ← raw benchmark data Supabase (2880 rows)
│   │   └── exception_catalog.csv      ← 23 anomalous events catalog
│   └── processed/
│       └── paper_table.csv            ← statistical summary (Wilcoxon, effect size, CI)
│
└── figures/
    ├── fig1_neon_latency_heatmap.png
    ├── fig2_boxplot_by_level.png
    ├── fig3_latency_comparison_sf1.png
    ├── fig4_scalability_by_level.png
    └── fig5_significance_effect_size.png
```

---

## ⚡ Quick Start

### 1. Install Dependencies

```bash
pip install psycopg2-binary pandas scipy matplotlib python-dotenv
```

### 2. Set Connection Strings

Create a `.env` file in the project root:

```env
NEON_DSN=postgresql://user:password@ep-xxx.ap-southeast-1.aws.neon.tech/neondb?sslmode=require
SUPABASE_DSN=postgresql://postgres:password@db.xxx.supabase.co:6543/postgres
```

> ⚠️ **Supabase:** Use the **Transaction Pooler** (port **6543** / PgBouncer), not the direct connection (port 5432).  
> This is intentional — the paper measures the full platform stack including pooler behavior.

Or set as environment variables:

```bash
# Linux / macOS
export NEON_DSN="postgresql://..."
export SUPABASE_DSN="postgresql://..."

# Windows
set NEON_DSN=postgresql://...
set SUPABASE_DSN=postgresql://...
```

### 3. Run Benchmark

```bash
# Run on Neon (SF1, SF5, SF10)
python naura_benchmark_FINAL.py --platform neon --sf 1 5 10

# Run on Supabase (SF1, SF5, SF10)
python naura_benchmark_FINAL.py --platform supabase --sf 1 5 10

# If interrupted, just re-run the same command → resumes automatically
```

### 4. Analyze Results & Generate Figures

```bash
python naura_benchmark_FINAL.py --analyze
```

Output: `results/paper_table.csv` + all figures in `results/figures/`

---

## 🔬 Benchmark Design

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| Valid runs per query per SF | 30 | Sufficient for Wilcoxon signed-rank + 95% bootstrap CI |
| Warmup runs (discarded) | 2 | Eliminates first cold-start |
| Cooling between runs | 500ms | Reduces artificial pool pressure |
| Cold-start threshold | latency > 3× median | Flag and replace (documented in exception catalog) |
| Dataset seed | 42 | Reproducibility |
| Scale factors | SF1, SF5, SF10 | 100K / 500K / 1M transactions |
| Region | ap-southeast-1 (Singapore) | Both platforms |
| Client location | Jakarta, Indonesia | Real network conditions |

### Query Complexity Levels

| Level | Queries | SQL Pattern |
|-------|---------|-------------|
| L1 | Q1–Q4 | Single-table GROUP BY / COUNT / SUM |
| L2 | Q5–Q8 | Multi-table JOIN (2–4 tables) + aggregation |
| L3 | Q9–Q12 | Window functions: RANK(), LAG(), ROW_NUMBER() |
| L4 | Q13–Q16 | Nested CTEs (4–6 levels): full RFM pipeline |

### Database Schema

5 tables representing a multi-tenant Jakarta retail ecosystem:

- `tenant` — 20 retailers (fashion, F&B, electronics, etc.)
- `member` — loyalty program members with tier (Bronze/Silver/Gold/Platinum)
- `product` — 500 SKUs across 8 categories
- `transaction` — transaction header with payment method, channel, status
- `transaction_detail` — line items linked to product

Scale factors multiply the base transaction count:

| Scale Factor | Transactions | Line Items | Approx. DB Size |
|---|---|---|---|
| SF1 | ~500K | ~2.25M | ~300 MB |
| SF5 | ~2.5M | ~11.25M | ~1.5 GB |
| SF10 | ~5M | ~22.5M | ~3.0 GB |

---

## 📊 Key Findings (SF1)

| Query | Level | Neon (ms) | Supabase (ms) | Winner | Effect Size r |
|---|---|---|---|---|---|
| Q1 monetary per member | L1 | 554 | 344 | **Supabase** | 1.00 (Large) |
| Q2 frequency per member | L1 | 767 | 527 | **Supabase** | 1.00 (Large) |
| Q4 revenue by payment channel | L1 | 853 | 991 | **Neon** | 0.91 (Large) |
| Q5 revenue per member tier | L2 | 689 | 838 | **Neon** | 1.00 (Large) |
| Q7 product category revenue | L2 | 1,737 | 3,467 | **Neon** | 1.00 (Large) |
| Q8 top products by member tier | L2 | 1,843 | 3,631 | **Neon** | 1.00 (Large) |
| Q10 member spend trajectory | L3 | 6,511 | 4,924 | **Supabase** | 0.94 (Large) ⚠️ |
| Q13 RFM base scoring | L4 | 2,140 | 3,959 | **Neon** | 1.00 (Large) |
| Q16 full RFM pipeline | L4 | 2,344 | 2,926 | **Neon** | 0.89 (Large) |

> ⚠️ **Q10 Anomaly:** Neon is 32% slower than Supabase on the member spend trajectory query — the largest absolute latency gap in the entire benchmark. LAG() over 50K member partitions appears to incur additional overhead under Neon's disaggregated storage architecture.

Statistical tests: Wilcoxon signed-rank, Bonferroni-corrected α = 0.003125 (16 comparisons per SF).

---

## 🚨 Exception Catalog Summary

| # | Category | Platform | Events | Description |
|---|---|---|---|---|
| E01–E06 | Cold-Start Penalty | Neon | 6× | 1.2–4.7s latency spike after ≥5 min idle |
| E07–E08 | Cold-Start Penalty | Supabase | 2× | <0.8s spike from free-tier burst quota |
| E09–E17 | Connection Pool Artifact | Supabase | 9× | PgBouncer pool exhaustion adds 150–600ms |
| E18–E20 | CTE Materialization | Neon | 3× | PG16 inlines CTEs → 200–400ms advantage |
| E21–E23 | CTE Materialization | Supabase | 3× | PG15 treats NTILE() result as optimization fence |

---

## 🖥️ Platform Configurations

| Parameter | Neon | Supabase |
|---|---|---|
| PostgreSQL Version | 16.x | 15.x |
| Plan | Free tier (Serverless) | Free plan |
| Region | ap-southeast-1 | ap-southeast-1 |
| Connection | Direct PostgreSQL string | PgBouncer Transaction Pooler (port 6543) |
| Autosuspend | 5 minutes idle | N/A |
| Pool size | N/A | 15 connections (free tier default) |

---

## 📦 Reproducibility

All scripts use `seed=42` for deterministic dataset generation. To fully reproduce:

1. Clone this repository
2. Set up `.env` with your own Neon and Supabase credentials (ap-southeast-1 region recommended)
3. Run benchmark for both platforms
4. Run `--analyze` to regenerate `paper_table.csv` and all figures

The raw CSVs in `data/raw/` contain the exact measurements from the paper (timestamped, with cold-start flags).

---

## 📚 Citation

If you use this benchmark or dataset, please cite:

```
[Author]. (2025). Architectural Trade-offs in Serverless PostgreSQL: A Scale-Factor Benchmark 
of Neon versus Supabase for Multi-Tenant Retail RFM Analytics in Jakarta SMEs. 
PRADITA University, Jakarta, Indonesia.
```

---

## 📄 License

MIT License — see `LICENSE` for details.
