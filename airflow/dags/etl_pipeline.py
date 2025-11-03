from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.operators.bash import BashOperator
from datetime import datetime
import psycopg2
import pandas as pd
import os

DAG_ID = "customer_elt_pipeline"

# PostgreSQL Connections
def connect_source_db():
    """Connect to the MASSIVE 33.7M customer database"""
    try:
        conn = psycopg2.connect(
            host='ecommerce_clothing_analytics-postgres-1',
            port=5432,
            database='ecommerce_clothing',
            user='postgres',
            password='password',
            connect_timeout=10
        )
        # Test the connection
        cur = conn.cursor()
        cur.execute('SELECT 1')
        cur.close()
        print("✅ Connected successfully to source database")
        return conn
    except Exception as e:
        print(f"❌ Connection failed: {e}")
        raise Exception("❌ Could not connect to source database")

        
def connect_postgres_db():
    """Connect to our internal data warehouse"""
    return psycopg2.connect(
        host="postgres-de",
        port=5432,
        database="data_warehouse", 
        user="de_user", 
        password="de_password"
    )

# Snowflake Connection
def connect_snowflake():
    try:
        import snowflake.connector
        ctx = snowflake.connector.connect(
            user=os.getenv('SNOWFLAKE_USER'),
            password=os.getenv('SNOWFLAKE_PASSWORD'),
            account=os.getenv('SNOWFLAKE_ACCOUNT'),
            warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
            database=os.getenv('SNOWFLAKE_DATABASE'),
            schema=os.getenv('SNOWFLAKE_SCHEMA')
        )
        print("✅ Snowflake connection successful")
        return ctx
    except Exception as e:
        print(f"❌ Snowflake connection failed: {e}")
        return None

def create_tables():
    """Create tables for raw data and let dbt handle transformed tables"""
    # Create PostgreSQL table (keep for operational needs)
    conn_pg = connect_postgres_db()
    cur_pg = conn_pg.cursor()
    cur_pg.execute("""
        CREATE TABLE IF NOT EXISTS dim_customers (
            customer_id INTEGER PRIMARY KEY,
            first_name VARCHAR(100), 
            last_name VARCHAR(100),
            email VARCHAR(255), 
            city VARCHAR(100),
            full_name VARCHAR(255),
            email_domain VARCHAR(100),
            loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn_pg.commit()
    conn_pg.close()
    print("✅ PostgreSQL table created/verified")
    
    # Create Snowflake RAW table (for storing all source data)
    ctx_sf = connect_snowflake()
    if ctx_sf:
        try:
            cur_sf = ctx_sf.cursor()
            
            # Create raw table with ACTUAL source columns
            cur_sf.execute("""
                CREATE TABLE IF NOT EXISTS raw_customers (
                    customer_id INTEGER,
                    first_name STRING,
                    last_name STRING,
                    email STRING,
                    gender STRING,
                    age INTEGER,
                    city STRING,
                    country STRING,
                    registration_date TIMESTAMP,
                    password STRING,
                    phone_verified BOOLEAN,
                    email_verified BOOLEAN,
                    phone_verification_code STRING,
                    email_verification_token STRING,
                    phone_verification_sent_at TIMESTAMP,
                    email_verification_sent_at TIMESTAMP,
                    address STRING,
                    state STRING,
                    pincode STRING,
                    phone STRING,
                    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
                )
            """)
            print("✅ Snowflake RAW table created/verified")
            
            ctx_sf.close()
        except Exception as e:
            print(f"❌ Snowflake table creation failed: {e}")
    else:
        print("⚠️ Skipping Snowflake table creation - no connection")
    
    return "Tables ready"

def extract_and_load_full_dataset():
    """Extract and load ALL 33.7M customers directly in batches - MEMORY EFFICIENT"""
    source_conn = connect_source_db()
    snowflake_conn = connect_snowflake()
    
    if not snowflake_conn:
        print("❌ Snowflake connection failed")
        return

    try:
        # Get total count for logging
        cursor = source_conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM customers")
        total_customers = cursor.fetchone()[0]
        cursor.close()

        print(f"🚀 Starting FULL extraction & loading of {total_customers:,} customers...")
        
        # Clear existing data
        snowflake_cur = snowflake_conn.cursor()
        snowflake_cur.execute("TRUNCATE TABLE raw_customers")
        print("🧹 Cleared existing raw_customers table")

        # Process in manageable batches
        batch_size = 5000  # Smaller batches to avoid memory issues
        offset = 0
        total_loaded = 0
        
        while True:
            print(f"🔄 Processing batch {offset:,} to {offset + batch_size:,}...")

            cursor = source_conn.cursor()
            cursor.execute(f"""
                SELECT 
                    customer_id, first_name, last_name, email, gender, age, city, country,
                    registration_date, password, phone_verified, email_verified,
                    phone_verification_code, email_verification_token, 
                    phone_verification_sent_at, email_verification_sent_at,
                    address, state, pincode, phone
                FROM customers
                ORDER BY customer_id
                LIMIT {batch_size} OFFSET {offset}
            """)

            rows = cursor.fetchall()
            if not rows:
                break  # No more records

            # Load directly to Snowflake without storing in memory
            snowflake_cur.executemany("""
                INSERT INTO raw_customers (
                    customer_id, first_name, last_name, email, gender, age, city, country,
                    registration_date, password, phone_verified, email_verified,
                    phone_verification_code, email_verification_token, 
                    phone_verification_sent_at, email_verification_sent_at,
                    address, state, pincode, phone
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, rows)

            batch_count = len(rows)
            total_loaded += batch_count
            offset += batch_count
            
            print(f"📤 Loaded {batch_count:,} customers to Snowflake (Total: {total_loaded:,})")

            cursor.close()

            # Progress tracking
            if total_loaded % 100000 == 0:
                progress_pct = (total_loaded / total_customers) * 100
                print(f"📈 Progress: {total_loaded:,} / {total_customers:,} ({progress_pct:.1f}%)")

            # Small delay to prevent overwhelming resources
            import time
            time.sleep(0.1)

        # Verify final count
        snowflake_cur.execute("SELECT COUNT(*) FROM raw_customers")
        final_count = snowflake_cur.fetchone()[0]
        
        snowflake_cur.close()
        snowflake_conn.close()

        print(f"🎯 SUCCESS: Loaded {final_count:,} customers to Snowflake")
        return f"Loaded {final_count} customers"

    except Exception as e:
        print(f"❌ Extraction/Loading failed: {e}")
        import traceback
        traceback.print_exc()
        return f"Failed: {e}"
    finally:
        source_conn.close()
        print("🔧 Database connections closed")

def run_dbt_transformations():
    """Run dbt transformations using Python subprocess"""
    import subprocess
    import os
    
    dbt_dir = '/opt/airflow/dbt'
    
    try:
        print("🔄 Running dbt transformations...")
        print(f"Changing to dbt directory: {dbt_dir}")
        
        # Change to dbt directory first
        original_dir = os.getcwd()
        os.chdir(dbt_dir)
        print(f"Current directory: {os.getcwd()}")
        
        # Test dbt connection first (with proper directory context)
        print("🔧 Testing dbt connection...")
        test_result = subprocess.run(
            ['dbt', 'debug'],
            capture_output=True,
            text=True,
            cwd=dbt_dir  # Explicitly set working directory
        )
        
        print(f"dbt debug return code: {test_result.returncode}")
        print(f"dbt debug stdout: {test_result.stdout}")
        print(f"dbt debug stderr: {test_result.stderr}")
        
        if test_result.returncode != 0:
            print(f"❌ dbt debug failed")
            # Don't raise exception yet, try running dbt anyway
            print("⚠️ Continuing with dbt run despite debug failure...")
        
        # Run dbt transformations
        print("🚀 Running dbt transformations...")
        result = subprocess.run(
            ['dbt', 'run'],
            capture_output=True,
            text=True,
            cwd=dbt_dir  # Explicitly set working directory
        )
        
        print(f"dbt run return code: {result.returncode}")
        print(f"dbt run stdout: {result.stdout}")
        print(f"dbt run stderr: {result.stderr}")
        
        if result.returncode == 0:
            print("✅ dbt transformations completed successfully!")
            os.chdir(original_dir)
            return "dbt run successful"
        else:
            print(f"❌ dbt run failed with return code {result.returncode}")
            os.chdir(original_dir)
            raise Exception(f"dbt run failed: {result.stderr}")
            
    except Exception as e:
        print(f"❌ Error running dbt: {e}")
        # Ensure we return to original directory even on error
        if 'original_dir' in locals():
            os.chdir(original_dir)
        raise

def verify_final_data():
    """Verify final transformed data from dbt"""
    ctx = connect_snowflake()
    if not ctx:
        print("❌ Cannot verify - Snowflake connection failed")
        return
    
    try:
        cur = ctx.cursor()
        
        # Check count in final dbt model (assuming it's called dim_customers)
        cur.execute("SELECT COUNT(*) FROM dim_customers")
        count = cur.fetchone()[0]
        print(f"✅ Final data verification: {count:,} customers in dim_customers")
        
        # Show sample of final transformed data
        cur.execute("""
            SELECT customer_id, full_name, email, city, customer_segment, age 
            FROM dim_customers 
            LIMIT 5
        """)
        print("🔍 Sample final records:")
        for row in cur.fetchall():
            print(f"   {row}")
            
        # Show data lineage
        cur.execute("""
            SELECT 
                (SELECT COUNT(*) FROM raw_customers) as raw_count,
                (SELECT COUNT(*) FROM dim_customers) as final_count
        """)
        lineage = cur.fetchone()
        print(f"📊 Data Lineage - Raw: {lineage[0]:,}, Final: {lineage[1]:,}")
            
        ctx.close()
        return f"Verified {count} customers in final table"
        
    except Exception as e:
        print(f"❌ Final verification failed: {e}")
        return "Final verification failed"

with DAG(
    DAG_ID,
    default_args={'owner': 'data_engineer', 'retries': 1},
    description='ELT pipeline: Extract, Load Raw, Transform with dbt to Snowflake',
    start_date=datetime(2024, 1, 1),
    schedule_interval='0 6 * * *',
    catchup=False
) as dag:

    start = DummyOperator(task_id='start')
    create = PythonOperator(task_id='create_tables', python_callable=create_tables)
    
    # UPDATED: Combined extract and load for memory efficiency
    extract_and_load = PythonOperator(
        task_id='extract_and_load_full_dataset', 
        python_callable=extract_and_load_full_dataset
    )
    
    # Run dbt transformations
    run_dbt = PythonOperator(
        task_id='run_dbt_transformations',
        python_callable=run_dbt_transformations
    )
    
    # Verify final data from dbt
    verify_final = PythonOperator(
        task_id='verify_final_data', 
        python_callable=verify_final_data
    )
    
    end = DummyOperator(task_id='end')

    # UPDATED WORKFLOW: Combined extract & load for memory efficiency
    start >> create >> extract_and_load >> run_dbt >> verify_final >> end