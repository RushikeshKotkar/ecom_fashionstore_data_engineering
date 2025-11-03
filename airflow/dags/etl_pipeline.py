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

def extract_customers_raw():
    """Extract ALL columns from source for raw data layer"""
    conn = connect_source_db()

    try:
        # First, get total count for logging
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM customers")
        total_customers = cursor.fetchone()[0]
        cursor.close()

        print(f"🚀 Starting RAW extraction from {total_customers:,} customers...")
        print("📋 Extracting ALL columns for raw data layer...")

        # Extract only a sample for testing (50k records)
        sample_size = 50000
        batch_size = 5000

        all_customers = []
        offset = 0

        while offset < sample_size:
            print(f"🔄 Extracting batch {offset} to {offset + batch_size}...")

            cursor = conn.cursor()
            # USE ACTUAL COLUMNS FROM SOURCE DATABASE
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
                break

            # Convert to DataFrame with ACTUAL columns
            columns = [
                'customer_id', 'first_name', 'last_name', 'email', 'gender', 'age', 'city', 'country',
                'registration_date', 'password', 'phone_verified', 'email_verified',
                'phone_verification_code', 'email_verification_token', 
                'phone_verification_sent_at', 'email_verification_sent_at',
                'address', 'state', 'pincode', 'phone'
            ]
            df_batch = pd.DataFrame(rows, columns=columns)
            all_customers.append(df_batch)

            offset += len(rows)
            print(f"📥 Extracted {len(rows):,} customers with {len(columns)} columns (Total: {offset:,})")

            cursor.close()

            # Clear memory
            import gc
            gc.collect()

            if offset >= sample_size:
                print(f"🛑 Reached test limit of {sample_size:,} customers")
                break

        if all_customers:
            final_df = pd.concat(all_customers, ignore_index=True)
            print(f"🎯 SUCCESS: Extracted {len(final_df):,} customers with {len(final_df.columns)} columns")
            print(f"🔍 Columns extracted: {list(final_df.columns)}")
            return final_df
        else:
            print("❌ No data extracted")
            return pd.DataFrame()

    except Exception as e:
        print(f"❌ Extraction failed: {e}")
        import traceback
        traceback.print_exc()
        return pd.DataFrame()
    finally:
        conn.close()
        print("🔧 Database connection closed")

def load_raw_to_snowflake(**context):
    """Load raw, untransformed data to Snowflake with timestamp handling"""
    customers_df = context['ti'].xcom_pull(task_ids='extract_customers_raw')
    
    if customers_df.empty:
        print("❌ No data to load")
        return "No data loaded"
    
    print(f"🔄 Loading RAW data to Snowflake: {len(customers_df)} customers...")
    print(f"📊 RAW DataFrame columns: {list(customers_df.columns)}")
    
    ctx = connect_snowflake()
    if not ctx:
        print("❌ Skipping Snowflake load - connection failed")
        return "Snowflake connection failed"
    
    try:
        cur = ctx.cursor()
        
        # Truncate raw table first (for idempotency)
        cur.execute("TRUNCATE TABLE raw_customers")
        print("🧹 Truncated raw_customers table")
        
        # Convert DataFrame and handle timestamp conversions
        data = []
        for _, row in customers_df.iterrows():
            # Convert pandas Timestamp to Python datetime for Snowflake compatibility
            row_data = []
            for val in row:
                if pd.isna(val):
                    row_data.append(None)
                elif isinstance(val, pd.Timestamp):
                    row_data.append(val.to_pydatetime())
                else:
                    row_data.append(val)
            data.append(tuple(row_data))
        
        # Use executemany for batch processing
        batch_size = 1000
        inserted_count = 0
        
        for i in range(0, len(data), batch_size):
            batch = data[i:i + batch_size]
            
            # Parameterized query for ACTUAL columns
            insert_query = """
                INSERT INTO raw_customers (
                    customer_id, first_name, last_name, email, gender, age, city, country,
                    registration_date, password, phone_verified, email_verified,
                    phone_verification_code, email_verification_token, 
                    phone_verification_sent_at, email_verification_sent_at,
                    address, state, pincode, phone
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """
            
            cur.executemany(insert_query, batch)
            inserted_count += len(batch)
            
            if (i // batch_size) % 10 == 0:
                print(f"📤 Snowflake RAW: Loaded {inserted_count}/{len(customers_df)} customers...")
        
        # Get final count
        cur.execute("SELECT COUNT(*) FROM raw_customers")
        total_count = cur.fetchone()[0]
        ctx.close()
        
        print(f"❄️ Snowflake RAW: Successfully loaded {inserted_count} raw customers. Total: {total_count}")
        return f"Loaded {inserted_count} raw customers to Snowflake"
        
    except Exception as e:
        print(f"❌ Snowflake RAW load failed: {e}")
        import traceback
        traceback.print_exc()
        return f"RAW load failed: {e}"

def run_dbt_transformations():
    """Run dbt transformations using Python subprocess"""
    import subprocess
    import os
    import sys
    
    try:
        # Change to dbt directory
        dbt_dir = '/opt/airflow/dbt'
        original_dir = os.getcwd()
        os.chdir(dbt_dir)
        
        print("🔄 Running dbt transformations...")
        print(f"Current directory: {os.getcwd()}")
        print(f"Python executable: {sys.executable}")
        
        # Try multiple ways to run dbt
        commands_to_try = [
            [sys.executable, '-m', 'dbt', 'run'],
            ['dbt', 'run'],
            ['/home/airflow/.local/bin/dbt', 'run']
        ]
        
        for cmd in commands_to_try:
            try:
                print(f"Trying command: {' '.join(cmd)}")
                result = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    timeout=300  # 5 minute timeout
                )
                
                if result.returncode == 0:
                    print("✅ dbt transformations completed successfully!")
                    print("dbt output:", result.stdout)
                    os.chdir(original_dir)  # Return to original directory
                    return "dbt run successful"
                else:
                    print(f"Command failed with return code {result.returncode}")
                    print("STDOUT:", result.stdout)
                    print("STDERR:", result.stderr)
                    
            except FileNotFoundError:
                print(f"Command not found: {cmd[0]}")
                continue
            except subprocess.TimeoutExpired:
                print(f"Command timed out: {' '.join(cmd)}")
                os.chdir(original_dir)
                raise
        
        # If all commands failed
        raise Exception("All dbt command attempts failed")
            
    except Exception as e:
        print(f"❌ Error running dbt: {e}")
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
    
    # UPDATED: Extract RAW data (all columns)
    extract_raw = PythonOperator(
        task_id='extract_customers_raw', 
        python_callable=extract_customers_raw
    )
    
    # NEW: Load raw data to Snowflake
    load_raw = PythonOperator(
        task_id='load_raw_to_snowflake', 
        python_callable=load_raw_to_snowflake
    )
    
    # NEW: Run dbt transformations with PythonOperator
    run_dbt = PythonOperator(
        task_id='run_dbt_transformations',
        python_callable=run_dbt_transformations,
        dag=dag
    )
    
    # UPDATED: Verify final data from dbt
    verify_final = PythonOperator(
        task_id='verify_final_data', 
        python_callable=verify_final_data
    )
    
    end = DummyOperator(task_id='end')

    # UPDATED WORKFLOW: ELT with dbt
    start >> create >> extract_raw >> load_raw >> run_dbt >> verify_final >> end