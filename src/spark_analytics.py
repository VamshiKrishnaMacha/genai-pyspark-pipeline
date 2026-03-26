"""
Spark Analytics Module

This module provides analytics functions using PySpark.
"""

import logging
from typing import Dict, Any, List, Optional
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, sum, avg, count, max, min, year, month, desc, lag, round as spark_round
from pyspark.sql.window import Window

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SparkAnalytics:
    """
    A class for performing analytics operations using PySpark.
    """

    def __init__(self, spark: SparkSession):
        """
        Initialize the SparkAnalytics.

        Args:
            spark: PySpark SparkSession
        """
        self.spark = spark
        logger.info("Initialized SparkAnalytics")

    def load_data(self, path: str, format: str = "parquet") -> DataFrame:
        """
        Load data from specified path.

        Args:
            path: Input path
            format: File format (default: parquet)

        Returns:
            DataFrame: Loaded DataFrame
        """
        logger.info(f"Loading data from {path} in {format} format")
        df = self.spark.read.format(format).load(path)
        logger.info(f"Loaded {df.count()} records")
        return df

    def customer_analytics(self, customer_df: DataFrame, order_df: DataFrame, product_df: DataFrame) -> Dict[str, Any]:
        """
        Perform customer analytics.

        Args:
            customer_df: Customer DataFrame
            order_df: Order DataFrame
            product_df: Product DataFrame

        Returns:
            Dict containing analytics results
        """
        logger.info("Performing customer analytics...")

        # Join orders with products to get amounts
        order_product_df = order_df.join(product_df, "product_id", "inner") \
            .withColumn("total_amount", col("price") * col("quantity"))

        # Join with customers
        joined_df = customer_df.join(order_product_df, "customer_id", "inner")

        # Calculate total spending per customer
        customer_spending = joined_df.groupBy("customer_id", "name", "age", "city", "country") \
            .agg(sum("total_amount").alias("total_spending"),
                 count("order_id").alias("order_count"),
                 sum("quantity").alias("total_quantity"),
                 avg("total_amount").alias("avg_order_value")) \
            .orderBy(desc("total_spending"))

        # Age group analysis
        age_groups = customer_spending.withColumn("age_group",
            col("age").cast("string")) \
            .groupBy("age_group") \
            .agg(count("customer_id").alias("customer_count"),
                 avg("total_spending").alias("avg_spending"))

        # Top customers by spending
        top_customers = customer_spending.limit(10).collect()

        results = {
            "total_customers": customer_df.count(),
            "total_orders": order_df.count(),
            "total_revenue": order_product_df.agg(sum("total_amount")).collect()[0][0],
            "avg_order_value": order_product_df.agg(avg("total_amount")).collect()[0][0],
            "top_customers": [{"name": row["name"], "total_spending": row["total_spending"]}
                             for row in top_customers],
            "age_group_analysis": [{"age_group": row["age_group"],
                                   "customer_count": row["customer_count"],
                                   "avg_spending": row["avg_spending"]}
                                  for row in age_groups.collect()]
        }

        logger.info("Customer analytics completed")
        return results

    def product_analytics(self, product_df: DataFrame, order_df: DataFrame) -> Dict[str, Any]:
        """
        Perform product analytics.

        Args:
            product_df: Product DataFrame
            order_df: Order DataFrame

        Returns:
            Dict containing analytics results
        """
        logger.info("Performing product analytics...")

        # Join orders with products
        joined_df = order_df.join(product_df, "product_id", "inner") \
            .withColumn("total_amount", col("price") * col("quantity"))

        # Product performance analysis
        product_performance = joined_df.groupBy("product_id", "name", "category", "price") \
            .agg(sum("quantity").alias("total_quantity_sold"),
                 sum("total_amount").alias("total_revenue"),
                 count("order_id").alias("order_count"),
                 avg("rating").alias("avg_rating")) \
            .orderBy(desc("total_revenue"))

        # Category analysis
        category_analysis = product_performance.groupBy("category") \
            .agg(sum("total_revenue").alias("category_revenue"),
                 sum("total_quantity_sold").alias("category_quantity"),
                 count("product_id").alias("product_count"),
                 avg("avg_rating").alias("avg_category_rating")) \
            .orderBy(desc("category_revenue"))

        # Top products
        top_products = product_performance.limit(10).collect()

        results = {
            "total_products": product_df.count(),
            "top_products": [{"name": row["name"],
                             "category": row["category"],
                             "total_revenue": row["total_revenue"],
                             "total_quantity_sold": row["total_quantity_sold"]}
                            for row in top_products],
            "category_analysis": [{"category": row["category"],
                                  "category_revenue": row["category_revenue"],
                                  "category_quantity": row["category_quantity"],
                                  "product_count": row["product_count"],
                                  "avg_category_rating": row["avg_category_rating"]}
                                for row in category_analysis.collect()]
        }

        logger.info("Product analytics completed")
        return results

    def order_analytics(self, order_df: DataFrame, product_df: DataFrame) -> Dict[str, Any]:
        """
        Perform order analytics.

        Args:
            order_df: Order DataFrame
            product_df: Product DataFrame

        Returns:
            Dict containing analytics results
        """
        logger.info("Performing order analytics...")

        # Join orders with products
        joined_df = order_df.join(product_df, "product_id", "inner") \
            .withColumn("total_amount", col("price") * col("quantity"))

        # Monthly trends
        monthly_trends = joined_df.withColumn("year", year("order_date")) \
            .withColumn("month", month("order_date")) \
            .groupBy("year", "month") \
            .agg(sum("total_amount").alias("monthly_revenue"),
                 count("order_id").alias("order_count"),
                 sum("quantity").alias("monthly_quantity")) \
            .orderBy("year", "month")

        # Order quantity distribution
        quantity_dist = joined_df.groupBy("quantity") \
            .agg(count("order_id").alias("order_count")) \
            .orderBy("quantity")

        results = {
            "total_orders": order_df.count(),
            "avg_quantity_per_order": order_df.agg(avg("quantity")).collect()[0][0],
            "total_revenue": joined_df.agg(sum("total_amount")).collect()[0][0],
            "monthly_trends": [{"year": row["year"],
                               "month": row["month"],
                               "monthly_revenue": row["monthly_revenue"],
                               "order_count": row["order_count"],
                               "monthly_quantity": row["monthly_quantity"]}
                              for row in monthly_trends.collect()],
            "quantity_distribution": [{"quantity": row["quantity"],
                                      "order_count": row["order_count"]}
                                    for row in quantity_dist.collect()]
        }

        logger.info("Order analytics completed")
        return results

    def save_results(self, results: Dict[str, Any], path: str) -> None:
        """
        Save analytics results to JSON file.

        Args:
            results: Analytics results dictionary
            path: Output path
        """
        import json
        logger.info(f"Saving results to {path}")
        with open(path, 'w') as f:
            json.dump(results, f, indent=2, default=str)
        logger.info("Results saved successfully")


class SalesAnalytics:
    """
    A class for performing sales analytics operations using PySpark.
    """

    def __init__(self, spark: Optional[SparkSession] = None):
        """
        Initialize the SalesAnalytics.

        Args:
            spark: PySpark SparkSession (optional, will create if not provided)
        """
        if spark is None:
            self.spark = self.create_spark_session()
        else:
            self.spark = spark
        logger.info("Initialized SalesAnalytics")

    def create_spark_session(self) -> SparkSession:
        """
        Create and configure a Spark session for local mode.

        Returns:
            SparkSession: Configured Spark session
        """
        logger.info("Creating Spark session...")

        spark = SparkSession.builder \
            .appName("Sales Analytics") \
            .master("local[*]") \
            .config("spark.driver.memory", "2g") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
            .config("spark.hadoop.fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem") \
            .getOrCreate()

        logger.info("Spark session created successfully")
        return spark

    def load_parquet(self, path: str) -> DataFrame:
        """
        Load data from Parquet files.

        Args:
            path: Path to the Parquet files

        Returns:
            DataFrame: Loaded DataFrame
        """
        logger.info(f"Loading Parquet data from {path}")
        df = self.spark.read.parquet(path)
        logger.info(f"Loaded {df.count()} records from {path}")
        return df

    def top_customers_by_revenue(self, orders_df: DataFrame, products_df: DataFrame, n: int = 10) -> DataFrame:
        """
        Find top customers by total revenue.

        Args:
            orders_df: Orders DataFrame
            products_df: Products DataFrame
            n: Number of top customers to return

        Returns:
            DataFrame: Top customers with their total revenue
        """
        logger.info(f"Finding top {n} customers by revenue...")

        # Join orders with products to get revenue per order
        joined_df = orders_df.join(products_df, "product_id", "inner") \
            .withColumn("order_revenue", col("price") * col("quantity"))

        # Group by customer and sum revenue
        customer_revenue = joined_df.groupBy("customer_id") \
            .agg(sum("order_revenue").alias("total_revenue"),
                 count("order_id").alias("total_orders"),
                 sum("quantity").alias("total_quantity")) \
            .orderBy(desc("total_revenue")) \
            .limit(n)

        logger.info(f"Found top {n} customers by revenue")
        return customer_revenue

    def sales_by_category(self, orders_df: DataFrame, products_df: DataFrame) -> DataFrame:
        """
        Calculate sales by product category.

        Args:
            orders_df: Orders DataFrame
            products_df: Products DataFrame

        Returns:
            DataFrame: Sales summary by category
        """
        logger.info("Calculating sales by category...")

        # Join orders with products
        joined_df = orders_df.join(products_df, "product_id", "inner") \
            .withColumn("order_revenue", col("price") * col("quantity"))

        # Group by category
        category_sales = joined_df.groupBy("category") \
            .agg(sum("order_revenue").alias("total_revenue"),
                 sum("quantity").alias("total_units_sold"),
                 count("order_id").alias("total_orders"),
                 avg("order_revenue").alias("avg_order_value")) \
            .orderBy(desc("total_revenue"))

        logger.info("Sales by category calculated")
        return category_sales

    def monthly_trends(self, orders_df: DataFrame, products_df: DataFrame) -> DataFrame:
        """
        Calculate monthly revenue trends with month-over-month growth.

        Args:
            orders_df: Orders DataFrame
            products_df: Products DataFrame

        Returns:
            DataFrame: Monthly trends with growth percentages
        """
        logger.info("Calculating monthly revenue trends...")

        # Join orders with products
        joined_df = orders_df.join(products_df, "product_id", "inner") \
            .withColumn("order_revenue", col("price") * col("quantity"))

        # Group by year and month
        monthly_revenue = joined_df.withColumn("year", year("order_date")) \
            .withColumn("month", month("order_date")) \
            .groupBy("year", "month") \
            .agg(sum("order_revenue").alias("monthly_revenue"),
                 count("order_id").alias("monthly_orders")) \
            .orderBy("year", "month")

        # Calculate month-over-month growth using window function
        window_spec = Window.orderBy("year", "month")

        monthly_trends_df = monthly_revenue \
            .withColumn("prev_month_revenue", lag("monthly_revenue").over(window_spec)) \
            .withColumn("revenue_growth_pct",
                       spark_round(
                           ((col("monthly_revenue") - col("prev_month_revenue")) / col("prev_month_revenue")) * 100, 2
                       )) \
            .filter(col("prev_month_revenue").isNotNull())  # Remove first month with no previous data

        logger.info("Monthly trends calculated with growth percentages")
        return monthly_trends_df