# config/settings.py
import os
from dataclasses import dataclass
from typing import Dict, Any

@dataclass
class DatabaseConfig:
    host: str
    database: str
    schema: str
    warehouse: str
    role: str

@dataclass
class SnowflakeConfig(DatabaseConfig):
    account: str
    username: str
    password: str = None
    private_key: str = None

class Config:
    def __init__(self):
        self.snowflake = SnowflakeConfig(
            account=os.getenv('SNOWFLAKE_ACCOUNT'),
            username=os.getenv('SNOWFLAKE_USER'),
            password=os.getenv('SNOWFLAKE_PASSWORD'),
            database=os.getenv('SNOWFLAKE_DATABASE', 'ECOMMERCE_DB'),
            schema=os.getenv('SNOWFLAKE_SCHEMA', 'RAW'),
            warehouse=os.getenv('SNOWFLAKE_WAREHOUSE', 'COMPUTE_WH'),
            role=os.getenv('SNOWFLAKE_ROLE', 'SYSADMIN')
        )
        
        self.airflow = {
            'retries': int(os.getenv('AIRFLOW_RETRIES', 3)),
            'retry_delay': int(os.getenv('AIRFLOW_RETRY_DELAY', 300))
        }

config = Config()