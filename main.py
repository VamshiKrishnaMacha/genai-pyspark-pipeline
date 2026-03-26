"""
Main Script for Synthetic Data Generation

This script generates synthetic e-commerce data using SyntheticDataGenerator.
"""

import logging
import time
from pathlib import Path
from pyspark.sql import SparkSession
from src.data_generator import SyntheticDataGenerator
from src.config import Config

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def get_file_size_mb(file_path: str) -> float:
    """
    Get file size in MB.

    Args:
        file_path: Path to the file

    Returns:
        File size in MB
    """
    if Path(file_path).exists():
        if Path(file_path).is_file():
            return Path(file_path).stat().st_size / (1024 * 1024)
        else:
            # Directory - sum all files
            total_size = 0
            for file in Path(file_path).rglob('*'):
                if file.is_file():
                    total_size += file.stat().st_size
            return total_size / (1024 * 1024)
    return 0.0


def main() -> None:
    """
    Main function to generate synthetic data.
    """
    logger.info("Starting synthetic data generation")

    # Ensure directories exist
    Config.ensure_directories()

    # Create Spark session for conversion
    spark = SparkSession.builder \
        .appName("Data Generation") \
        .master("local[*]") \
        .getOrCreate()

    # Get data paths
    paths = Config.get_data_paths()
    raw_data_path = paths["raw"]

    # Initialize data generator with smaller numbers for testing
    generator = SyntheticDataGenerator(
        num_customers=1000,   # Reduced for testing
        num_products=100,     # Reduced for testing
        num_orders=5000       # Reduced for testing
    )

    # Start timing
    start_time = time.time()

    # Generate all data
    logger.info("Generating synthetic data...")
    data = generator.generate_all_data()

    # End timing for generation
    generation_time = time.time() - start_time
    logger.info(".2f")

    # Convert to Spark DataFrames and save as Parquet
    logger.info("Converting to Spark DataFrames and saving...")

    # Save customers
    customers_df = spark.createDataFrame(data["customers"])
    customers_path = raw_data_path / "customers"
    customers_df.write.mode("overwrite").parquet(str(customers_path))
    customers_count = customers_df.count()
    customers_size = get_file_size_mb(str(customers_path))

    # Save products
    products_df = spark.createDataFrame(data["products"])
    products_path = raw_data_path / "products"
    products_df.write.mode("overwrite").parquet(str(products_path))
    products_count = products_df.count()
    products_size = get_file_size_mb(str(products_path))

    # Save orders
    orders_df = spark.createDataFrame(data["orders"])
    orders_path = raw_data_path / "orders"
    orders_df.write.mode("overwrite").parquet(str(orders_path))
    orders_count = orders_df.count()
    orders_size = get_file_size_mb(str(orders_path))

    # End timing for total process
    total_time = time.time() - start_time

    # Stop Spark session
    spark.stop()

    # Print results
    print("\n" + "="*50)
    print("SYNTHETIC DATA GENERATION COMPLETED")
    print("="*50)
    print(f"Generation time: {generation_time:.2f} seconds")
    print(f"Total time: {total_time:.2f} seconds")
    print()
    print("Generated data:")
    print(f"  Customers: {customers_count:,} records ({customers_size:.2f} MB)")
    print(f"  Products: {products_count:,} records ({products_size:.2f} MB)")
    print(f"  Orders: {orders_count:,} records ({orders_size:.2f} MB)")
    print()
    print("Files saved to:")
    print(f"  {customers_path}")
    print(f"  {products_path}")
    print(f"  {orders_path}")
    print("="*50)

    logger.info("Synthetic data generation completed successfully")


if __name__ == "__main__":
    main()