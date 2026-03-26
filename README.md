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