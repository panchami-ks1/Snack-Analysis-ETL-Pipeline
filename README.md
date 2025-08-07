# 🍟 Snack Analysis Pipeline (Starbucks vs McDonald's)

## 🚀 Project Overview

Analyze and compare nutritional facts (Calories, Fat, Protein) from Starbucks and McDonald's menus.

## 🧰 Tech Stack

- PySpark for ETL
- Apache Airflow for orchestration
- Docker Compose for local setup

## 📂 Project Structure

- `etl/snack_etl.py`: Spark ETL logic
- `dags/snack_etl_dag.py`: Airflow DAG
- `docker-compose.yml`: Local deployment

## ⚙️ Setup

```bash
docker-compose up -d
````
Access Airflow UI: http://localhost:8080

📊 Output

Processed results saved in output/avg_nutrition.


