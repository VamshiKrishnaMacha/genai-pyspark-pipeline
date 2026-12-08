<p align="center"><img src="docs/portfolio-banner.svg" alt="PySpark Analytics Pipeline — system overview" width="100%"></p>
<p align="center">
  <img alt="PySpark" src="https://img.shields.io/badge/PySpark-0f3452?style=for-the-badge">
  <img alt="Apache Spark" src="https://img.shields.io/badge/Apache%20Spark-0f3452?style=for-the-badge">
  <img alt="Parquet" src="https://img.shields.io/badge/Parquet-0f3452?style=for-the-badge">
  <img alt="Faker" src="https://img.shields.io/badge/Faker-0f3452?style=for-the-badge">
</p>
<p align="center"><a href="#implementation-snapshot"><img alt="Explore" src="https://img.shields.io/badge/EXPLORE-SYSTEM-0f766e?style=for-the-badge"></a> <a href="#project-navigation"><img alt="Source" src="https://img.shields.io/badge/BROWSE-SOURCE-2563eb?style=for-the-badge"></a> <a href="https://github.com/VamshiKrishnaMacha/genai-pyspark-pipeline/issues"><img alt="Issues" src="https://img.shields.io/badge/OPEN-ISSUES-334155?style=for-the-badge"></a></p>

## Implementation snapshot

<p align="center"><img src="docs/project-analysis.svg" alt="SYNTHETIC E-COMMERCE / INPUT SCALE" width="100%"></p>

*The figures are the current generator configuration, not measured data volumes or benchmark results.*


| Component | Implementation |
|---|---|
| Input | Synthetic customers, products and orders using Faker and NumPy |
| Storage | Local Parquet datasets, written by `main.py` |
| Processing | PySpark DataFrames, joins, group-by and window functions |
| Output | Customer, product and order analytics; revenue summaries |

The current `main.py` configures 1,000 customers, 100 products and 5,000 target orders for its local test run; these are configuration values, not measured throughput. The README does not claim benchmark results or a production deployment.

```bash
pip install -r requirements.txt
python main.py
```

Run from the repository root with a compatible Java/Spark environment. Review `run_analytics.py` and `src/spark_analytics.py` before executing the analytics entry point: their integration has not been validated in this documentation update.

## Project navigation

```mermaid
flowchart LR
 A["Synthetic commerce"] --> B["Parquet storage"] --> C["Spark analytics"]
```

[main.py](main.py) · [run_analytics.py](run_analytics.py) · [demo_sales_analytics.py](demo_sales_analytics.py) · [src/](src/) · [data/](data/) · [requirements.txt](requirements.txt)

<details open><summary><b>Repository map — selected files</b></summary>

```text
├── main.py
├── run_analytics.py
├── demo_sales_analytics.py
├── src/
├── data/
└── requirements.txt
```
</details>

**Keywords:** PySpark · Apache Spark · Parquet · Faker · Synthetic commerce · Parquet storage · Spark analytics

## Project documentation

# PySpark Analytics Pipeline

This project provides a PySpark-based analytics pipeline for data processing and analysis.

## Project Structure

```
genai-pyspark-pipeline/
├── src/
│   ├── __init__.py
│   ├── data_generator.py
│   ├── spark_analytics.py
│   └── config.py
├── data/
│   ├── raw/
│   └── processed/
├── tests/
├── notebooks/
├── requirements.txt
├── README.md
└── .gitignore
```

## Installation

1. Clone the repository
2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

## Usage

1. Generate sample data using `data_generator.py`
2. Run analytics using `spark_analytics.py`
3. View results in the `data/processed/` directory

## Features

- Data generation with Faker
- PySpark analytics functions
- Configurable settings
- Comprehensive logging
