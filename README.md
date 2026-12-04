# Food Orders & Restaurants — Apache Spark ETL Pipeline

![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID-00ADD8?logo=databricks&logoColor=white)
![Hadoop YARN](https://img.shields.io/badge/Hadoop-YARN%20%26%20HDFS-66CCFF?logo=apachehadoop&logoColor=black)

Two-stage Big Data ETL pipeline built with **PySpark DataFrame API** on **Hadoop YARN** and **Delta Lake**, developed as part of the **Big Data** course at **Poznan University of Technology** (Dataset 15: `food-orders-restaurants`).

## Pipeline Overview

1. **Stage 1 (`MapReduce` → HDFS `/tmp/output1`):** Aggregates order logs (`datasource1`) by `(restaurant_id, payment_type, order_year)` to compute order counts, average order value, and cancellation counts. Stored as **JSON Lines**.
2. **Stage 2 (`Hive` → Delta Lake `default.output`):** Joins Stage 1 results with restaurant metadata (`datasource4`), calculates weighted average prices, cancellation ratios, within-country cuisine rankings (`rank()`), and order deviations using single-pass window functions.

## Repository Structure

```text
├── ApacheSpark-projekt2.ipynb      # Main PySpark JupyterLab notebook
├── scripts/
│   └── generate_sample_data.py     # Optional synthetic data generator for smoke tests
├── .gitignore
└── README.md
```

## Running Locally (`BigData25` Docker)

1. **Upload datasets to HDFS** (place `datasource1` and `datasource4` inside `./input` first):
   ```bash
   docker cp ./input <master_container>:/tmp/zestaw15
   docker exec -it <master_container> bash -c "
     hdfs dfs -mkdir -p /tmp/zestaw15 &&
     hdfs dfs -put /tmp/zestaw15/datasource1 /tmp/zestaw15/ &&
     hdfs dfs -put /tmp/zestaw15/datasource4 /tmp/zestaw15/
   "
   ```
   *(Optional)* Generate a small test sample locally: `python3 scripts/generate_sample_data.py --output-dir ./sample_data`

2. **Run the notebook in JupyterLab** (`http://localhost:8888`, **Python 3** kernel):
   * Upload and open `ApacheSpark-projekt2.ipynb`.
   * Set `input_dir = "/tmp/zestaw15"` in the configuration cell.
   * Run **Kernel → Restart Kernel and Run All Cells...**.
