"""
Configuration Module

This module contains configuration settings for the PySpark analytics pipeline.
"""

import logging
from typing import Dict, Any
from pathlib import Path

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class Config:
    """
    Configuration class for the analytics pipeline.
    """

    # Spark configuration
    SPARK_CONFIG: Dict[str, str] = {
        "spark.app.name": "PySpark Analytics Pipeline",
        "spark.master": "local[*]",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.driver.memory": "2g",
        "spark.executor.memory": "2g"
    }

    # Data paths
    BASE_DIR: Path = Path(__file__).parent.parent
    DATA_RAW_DIR: Path = BASE_DIR / "data" / "raw"
    DATA_PROCESSED_DIR: Path = BASE_DIR / "data" / "processed"
    RESULTS_DIR: Path = BASE_DIR / "results"

    # Data generation settings
    NUM_CUSTOMERS: int = 1000
    NUM_TRANSACTIONS_MULTIPLIER: int = 2  # transactions per customer

    # File formats
    DATA_FORMAT: str = "parquet"
    RESULTS_FORMAT: str = "json"

    # Logging configuration
    LOG_LEVEL: str = "INFO"
    LOG_FORMAT: str = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"

    @classmethod
    def get_spark_config(cls) -> Dict[str, str]:
        """
        Get Spark configuration.

        Returns:
            Dict containing Spark configuration
        """
        logger.info("Retrieving Spark configuration")
        return cls.SPARK_CONFIG.copy()

    @classmethod
    def get_data_paths(cls) -> Dict[str, Path]:
        """
        Get data directory paths.

        Returns:
            Dict containing data paths
        """
        logger.info("Retrieving data paths")
        return {
            "raw": cls.DATA_RAW_DIR,
            "processed": cls.DATA_PROCESSED_DIR,
            "results": cls.RESULTS_DIR
        }

    @classmethod
    def ensure_directories(cls) -> None:
        """
        Ensure all required directories exist.
        """
        logger.info("Ensuring directories exist")
        directories = [cls.DATA_RAW_DIR, cls.DATA_PROCESSED_DIR, cls.RESULTS_DIR]
        for directory in directories:
            directory.mkdir(parents=True, exist_ok=True)
            logger.info(f"Directory ensured: {directory}")

    @classmethod
    def get_generation_config(cls) -> Dict[str, Any]:
        """
        Get data generation configuration.

        Returns:
            Dict containing generation settings
        """
        logger.info("Retrieving generation configuration")
        return {
            "num_customers": cls.NUM_CUSTOMERS,
            "num_transactions_multiplier": cls.NUM_TRANSACTIONS_MULTIPLIER
        }