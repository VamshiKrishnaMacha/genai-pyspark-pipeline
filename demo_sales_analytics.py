"""
Demo script for SalesAnalytics class

This script demonstrates how to use the SalesAnalytics class with generated data.
"""

import logging
from pathlib import Path
from src.spark_analytics import SalesAnalytics

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def main() -> None:
    """
    Demo the SalesAnalytics functionality.
    """
    logger.info("Starting SalesAnalytics demo")

    # Initialize SalesAnalytics (this creates the Spark session)
    analytics = SalesAnalytics()

    # Define data paths
    data_dir = Path("data/raw")
    orders_path = data_dir / "orders"
    products_path = data_dir / "products"

    try:
        # Load data
        logger.info("Loading data...")
        orders_df = analytics.load_parquet(str(orders_path))
        products_df = analytics.load_parquet(str(products_path))

        logger.info(f"Loaded {orders_df.count()} orders and {products_df.count()} products")

        # Top customers by revenue
        logger.info("Finding top 10 customers by revenue...")
        top_customers = analytics.top_customers_by_revenue(orders_df, products_df, n=10)
        top_customers.show(10, truncate=False)

        # Sales by category
        logger.info("Calculating sales by category...")
        category_sales = analytics.sales_by_category(orders_df, products_df)
        category_sales.show(truncate=False)

        # Monthly trends
        logger.info("Calculating monthly revenue trends...")
        monthly_trends = analytics.monthly_trends(orders_df, products_df)
        monthly_trends.show(truncate=False)

        logger.info("SalesAnalytics demo completed successfully")

    except Exception as e:
        logger.error(f"Error in demo: {str(e)}")
        raise
    finally:
        analytics.spark.stop()


if __name__ == "__main__":
    main()