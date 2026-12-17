# Snack Analysis ETL Pipeline (Starbucks vs. McDonald's)

A batch ETL pipeline using **Pandas**, **PySpark**, and **Apache Airflow** that ingests nutrition spreadsheets for McDonald's and Starbucks menus, harmonizes their schemas into a unified table, and computes per-brand average nutritional profiles (`Calories`, `Fat`, `Carbohydrates`, `Fiber`, and `Protein`).

---

## Overview

- **Multi-Source Extraction:** Reads 4 Excel workbooks under `data/` covering McDonald's menu items (260 items) and Starbucks drinks & food menus (532 combined rows across 3 sheets).
- **Schema Harmonization (`etl/snack_etl.py`):** Converts Excel inputs to CSV via Pandas, loads them into PySpark DataFrames, normalizes heterogeneous column names into a canonical schema (`Item`, `Calories`, `Fat`, `Carbohydrates`, `Fiber`, `Protein`, `Brand`), drops incomplete rows, and unions all sources via `unionByName`.
- **Aggregation & Export:** Groups by `Brand` (`McDonald's` vs. `Starbucks`) to calculate average nutritional values, prints the summary table to stdout, and writes a single-file CSV output (`coalesce(1)`) to `output/avg_nutrition`.
- **Orchestration (`dags/snack_etl_dag.py`):** Defines an Airflow DAG (`snack_etl_dag`) scheduled `@daily` with `catchup=False` and automatic retries (`retries=1`, `retry_delay=5m`).

---

## Pipeline Architecture

```mermaid
flowchart LR
    Excel["4 Excel Workbooks (data/*.xlsx)"] --> Pandas["Pandas Excel-to-CSV Conversion"]
    Airflow["Apache Airflow (snack_etl_dag @daily)"] -->|"BashOperator"| Pandas
    Pandas --> Spark["PySpark Schema Normalization + unionByName"]
    Spark --> Agg["groupBy(Brand).agg(avg Calories/Fat/Carbs/Fiber/Protein)"]
    Agg --> Out["output/avg_nutrition (CSV) + stdout"]
```

---

## Datasets Included (`data/`)

| File | Brand / Scope | Rows | Key Columns |
| :--- | :--- | ---: | :--- |
| `data/menu.xlsx` | McDonald's full menu | 260 | `Item`, `Calories`, `Total Fat`, `Carbohydrates`, `Dietary Fiber`, `Protein` (+ 18 more) |
| `data/starbucks-menu-nutrition-drinks.xlsx` | Starbucks drinks | 177 | Drink name (`Unnamed: 0`), `Calories`, `Fat (g)`, `Carb. (g)`, `Fiber (g)`, `Protein`, `Sodium` |
| `data/starbucks_drinkMenu_expanded.xlsx` | Starbucks drinks (expanded) | 242 | `Beverage`, `Calories`, `Total Fat (g)`, `Total Carbohydrates (g)`, `Dietary Fibre (g)`, `Protein (g)` (+ 12 more) |
| `data/starbucks-menu-nutrition-food.xlsx` | Starbucks food | 113 | Food name (`Unnamed: 0`), `Calories`, `Fat (g)`, `Carb. (g)`, `Fiber (g)`, `Protein (g)` |

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| **Compute & ETL** | Python 3, PySpark `3.5.0`, Pandas, `openpyxl` (for `.xlsx` reading) |
| **Orchestration** | Apache Airflow (`dags/snack_etl_dag.py`) |

---

## Project Structure

```text
Snack-Analysis-ETL-Pipeline/
├── dags/
│   └── snack_etl_dag.py                       # Airflow DAG (dag_id: snack_etl_dag)
├── data/
│   ├── menu.xlsx                              # McDonald's menu nutrition data
│   ├── starbucks-menu-nutrition-drinks.xlsx   # Starbucks drinks nutrition data
│   ├── starbucks-menu-nutrition-food.xlsx     # Starbucks food nutrition data
│   └── starbucks_drinkMenu_expanded.xlsx      # Starbucks expanded drinks nutrition data
├── etl/
│   └── snack_etl.py                           # Pandas + PySpark ETL script
├── requirements.txt                           # pyspark==3.5.0, pandas
└── README.md
```

---

## Setup & Usage

### Prerequisites
- Python 3.9+
- Java (JDK 8/11/17) required by PySpark `3.5.0`
- *(Optional)* Apache Airflow to run `dags/snack_etl_dag.py`

### Local Setup

```bash
git clone https://github.com/panchami-ks1/Snack-Analysis-ETL-Pipeline.git
cd Snack-Analysis-ETL-Pipeline

python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt openpyxl
```

Once the known script bugs below are fixed, run the ETL from the repository root:

```bash
python etl/snack_etl.py
```

Output is printed to the console and written to `output/avg_nutrition/`.

---

## Known Issues & Roadmap

This repository is currently a prototype with a few bugs/missing pieces to address before running end-to-end:

1. **Missing Imports (`etl/snack_etl.py`):** Add `import pandas as pd` and import `lit` from `pyspark.sql.functions`, and add `spark.stop()` at the end.
2. **Starbucks Drinks Schema Alignment:** `starbucks-menu-nutrition-drinks.xlsx` (`Fat (g)`, `Protein`) and `starbucks_drinkMenu_expanded.xlsx` (`Beverage`, `Total Fat (g)`, `Protein (g)`) have different column headers; normalize each file's columns *before* concatenating and coerce literal `'-'` placeholders to nulls so `.dropna()` does not drop all Starbucks drink rows.
3. **Missing Docker / Airflow Setup:** Add a `docker-compose.yml` and `Dockerfile` (referenced by the Airflow DAG's `/opt/airflow/etl/snack_etl.py` path), include `openpyxl` in `requirements.txt`, and update deprecated `schedule_interval` to `schedule`.
4. **Repo Hygiene:** Add a `.gitignore` for intermediate CSVs (`mcd_menu.csv`, `starbucks_*.csv`) and `output/`, and write unit tests for the schema-mapping transformations.
