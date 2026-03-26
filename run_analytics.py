"""
Run Analytics Script

This script runs all sales analytics operations using the SalesAnalytics class.
"""

import logging
import time
from pathlib import Path
from src.spark_analytics import SalesAnalytics

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def time_operation(operation_name: str):
    """
    Decorator to time operations.

    Args:
        operation_name: Name of the operation being timed
    """
    def decorator(func):
        def wrapper(*args, **kwargs):
            start_time = time.time()
            logger.info(f"Starting {operation_name}...")
            result = func(*args, **kwargs)
            end_time = time.time()
            execution_time = end_time - start_time
            logger.info(".2f")
            return result
        return wrapper
    return decorator


def main() -> None:
    """
    Main function to run all analytics operations.
    """
    logger.info("Starting analytics operations")

    # Initialize SalesAnalytics (creates Spark session)
    analytics = SalesAnalytics()

    try:
        # Define data paths
        data_dir = Path("data/raw").resolve()
        customers_path = data_dir / "customers"
        products_path = data_dir / "products"
        orders_path = data_dir / "orders"

        # Load data with timing
        @time_operation("data loading")
        def load_data():
            customers_df = analytics.load_parquet(f"file:///{customers_path}")
            products_df = analytics.load_parquet(f"file:///{products_path}")
            orders_df = analytics.load_parquet(f"file:///{orders_path}")
            return customers_df, products_df, orders_df

        customers_df, products_df, orders_df = load_data()

        logger.info(f"Data loaded: {customers_df.count()} customers, "
                   f"{products_df.count()} products, {orders_df.count()} orders")

        # Top customers by revenue
        @time_operation("top customers analysis")
        def run_top_customers():
            return analytics.top_customers_by_revenue(orders_df, products_df, n=10)

        top_customers = run_top_customers()
        print("\n" + "="*60)
        print("TOP 10 CUSTOMERS BY REVENUE")
        print("="*60)
        top_customers.show(10, truncate=False)

        # Sales by category
        @time_operation("sales by category analysis")
        def run_category_sales():
            return analytics.sales_by_category(orders_df, products_df)

        category_sales = run_category_sales()
        print("\n" + "="*60)
        print("SALES BY CATEGORY")
        print("="*60)
        category_sales.show(truncate=False)

        # Monthly trends
        @time_operation("monthly trends analysis")
        def run_monthly_trends():
            return analytics.monthly_trends(orders_df, products_df)

        monthly_trends = run_monthly_trends()
        print("\n" + "="*60)
        print("MONTHLY REVENUE TRENDS WITH GROWTH")
        print("="*60)
        monthly_trends.show(truncate=False)

        logger.info("All analytics operations completed successfully")

    except Exception as e:
        logger.error(f"Error during analytics operations: {str(e)}")
        raise
    finally:
        # Stop Spark session
        logger.info("Stopping Spark session...")
        analytics.spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    main()