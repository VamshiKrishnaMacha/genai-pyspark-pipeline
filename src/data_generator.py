"""
Data Generator Module

This module provides functionality to generate synthetic e-commerce data.
"""

import logging
import uuid
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional
import pandas as pd
import numpy as np
from faker import Faker
from tqdm import tqdm

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class SyntheticDataGenerator:
    """
    A class for generating synthetic e-commerce data using various distributions and libraries.
    """

    def __init__(self,
                 num_customers: int = 100000,
                 num_products: int = 10000,
                 num_orders: int = 1000000,
                 random_seed: Optional[int] = None):
        """
        Initialize the SyntheticDataGenerator.

        Args:
            num_customers: Number of customers to generate
            num_products: Number of products to generate
            num_orders: Number of orders to generate
            random_seed: Random seed for reproducibility
        """
        self.num_customers = num_customers
        self.num_products = num_products
        self.num_orders = num_orders
        self.faker = Faker()
        self.categories = ["Electronics", "Clothing", "Home", "Sports", "Books"]

        if random_seed is not None:
            np.random.seed(random_seed)
            Faker.seed(random_seed)

        logger.info(f"Initialized SyntheticDataGenerator with {num_customers} customers, "
                   f"{num_products} products, {num_orders} orders")

    def generate_customers(self) -> pd.DataFrame:
        """
        Generate customer data.

        Returns:
            pd.DataFrame: DataFrame with customer data
        """
        logger.info("Generating customer data...")

        customers = []
        for _ in tqdm(range(self.num_customers), desc="Generating customers"):
            # Age follows normal distribution around 35
            age = int(np.random.normal(35, 10))
            age = max(18, min(80, age))  # Clamp between 18 and 80

            customer = {
                "customer_id": str(uuid.uuid4()),
                "name": self.faker.name(),
                "email": self.faker.email(),
                "age": age,
                "city": self.faker.city(),
                "country": self.faker.country(),
                "registration_date": self.faker.date_between(start_date='-2y', end_date='today')
            }
            customers.append(customer)

        df = pd.DataFrame(customers)
        logger.info(f"Generated {len(df)} customer records")
        return df

    def generate_products(self) -> pd.DataFrame:
        """
        Generate product data.

        Returns:
            pd.DataFrame: DataFrame with product data
        """
        logger.info("Generating product data...")

        products = []
        for _ in tqdm(range(self.num_products), desc="Generating products"):
            product = {
                "product_id": str(uuid.uuid4()),
                "name": self.faker.sentence(nb_words=3)[:-1],  # Remove trailing period
                "category": np.random.choice(self.categories),
                "price": round(np.random.uniform(10, 500), 2),
                "stock": np.random.randint(0, 1000),
                "rating": round(np.random.uniform(1, 5), 1)
            }
            products.append(product)

        df = pd.DataFrame(products)
        logger.info(f"Generated {len(df)} product records")
        return df

    def generate_orders(self, customers_df: pd.DataFrame, products_df: pd.DataFrame) -> pd.DataFrame:
        """
        Generate order data using Pareto distribution for customer order frequency.

        Args:
            customers_df: DataFrame with customer data
            products_df: DataFrame with product data

        Returns:
            pd.DataFrame: DataFrame with order data
        """
        logger.info("Generating order data...")

        # Use Pareto distribution for customer order frequency (80/20 rule)
        # 20% of customers make 80% of orders
        customer_ids = customers_df['customer_id'].tolist()
        product_ids = products_df['product_id'].tolist()

        # Generate order counts per customer using Pareto distribution
        shape = 1.16  # Shape parameter for 80/20 distribution
        order_counts = np.random.pareto(shape, len(customer_ids))
        order_counts = np.round(order_counts / order_counts.sum() * self.num_orders).astype(int)

        # Ensure at least one order per customer and total matches num_orders
        order_counts = np.maximum(1, order_counts)
        total_orders = order_counts.sum()
        if total_orders > self.num_orders:
            # Reduce some counts
            excess = total_orders - self.num_orders
            indices = np.random.choice(len(order_counts), excess, replace=False)
            order_counts[indices] -= 1
        elif total_orders < self.num_orders:
            # Add to some counts
            deficit = self.num_orders - total_orders
            indices = np.random.choice(len(order_counts), deficit, replace=True)
            order_counts[indices] += 1

        orders = []
        order_id = 0

        for customer_idx, customer_id in tqdm(enumerate(customer_ids), desc="Generating orders"):
            num_orders_for_customer = order_counts[customer_idx]

            for _ in range(num_orders_for_customer):
                order = {
                    "order_id": str(uuid.uuid4()),
                    "customer_id": customer_id,
                    "product_id": np.random.choice(product_ids),
                    "quantity": np.random.randint(1, 11),  # 1-10
                    "order_date": self.faker.date_between(start_date='-1y', end_date='today')
                }
                orders.append(order)
                order_id += 1

        df = pd.DataFrame(orders)
        logger.info(f"Generated {len(df)} order records")
        return df

    def generate_all_data(self) -> Dict[str, pd.DataFrame]:
        """
        Generate all e-commerce data.

        Returns:
            Dict containing DataFrames for customers, products, and orders
        """
        logger.info("Starting complete data generation...")

        customers_df = self.generate_customers()
        products_df = self.generate_products()
        orders_df = self.generate_orders(customers_df, products_df)

        data = {
            "customers": customers_df,
            "products": products_df,
            "orders": orders_df
        }

        logger.info("Data generation completed successfully")
        return data

    def save_data(self, data: Dict[str, pd.DataFrame], output_dir: str) -> None:
        """
        Save generated data to CSV files.

        Args:
            data: Dictionary containing DataFrames
            output_dir: Output directory path
        """
        import os
        os.makedirs(output_dir, exist_ok=True)

        for name, df in data.items():
            file_path = os.path.join(output_dir, f"{name}.csv")
            df.to_csv(file_path, index=False)
            logger.info(f"Saved {name} data to {file_path}")