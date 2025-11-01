from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime
import psycopg2
import pandas as pd
import os

DAG_ID = "customer_etl_pipeline"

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
    # Create PostgreSQL table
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
    
    # Create Snowflake table
    ctx_sf = connect_snowflake()
    if ctx_sf:
        try:
            cur_sf = ctx_sf.cursor()
            cur_sf.execute("""
                CREATE TABLE IF NOT EXISTS dim_customers (
                    customer_id INTEGER,
                    first_name STRING,
                    last_name STRING,
                    email STRING,
                    city STRING,
                    full_name STRING,
                    email_domain STRING,
                    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
                )
            """)
            print("✅ Snowflake table created/verified")
            ctx_sf.close()
        except Exception as e:
            print(f"❌ Snowflake table creation failed: {e}")
    else:
        print("⚠️ Skipping Snowflake table creation - no connection")
    
    return "Tables ready"

def extract_customers():
    """Memory-efficient extraction for 33.7M customers"""
    conn = connect_source_db()

    try:
        # First, get total count for logging
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM customers")
        total_customers = cursor.fetchone()[0]
        cursor.close()

        print(f"🚀 Starting extraction from {total_customers:,} customers...")

        # Extract only a sample for testing (50k records)
        sample_size = 50000
        batch_size = 5000

        all_customers = []
        offset = 0

        while offset < sample_size:
            print(f"🔄 Extracting batch {offset} to {offset + batch_size}...")

            cursor = conn.cursor()
            cursor.execute(f"""
                SELECT customer_id, first_name, last_name, email, city
                FROM customers
                ORDER BY customer_id
                LIMIT {batch_size} OFFSET {offset}
            """)

            rows = cursor.fetchall()
            if not rows:
                break

            # Convert to DataFrame
            df_batch = pd.DataFrame(rows, columns=['customer_id', 'first_name', 'last_name', 'email', 'city'])
            all_customers.append(df_batch)

            offset += len(rows)
            print(f"📥 Extracted {len(rows):,} customers (Total: {offset:,})")

            cursor.close()

            # Clear memory
            import gc
            gc.collect()

            if offset >= sample_size:
                print(f"🛑 Reached test limit of {sample_size:,} customers")
                break

        if all_customers:
            final_df = pd.concat(all_customers, ignore_index=True)
            print(f"🎯 SUCCESS: Extracted {len(final_df):,} customers")
            print(f"🔍 DEBUG: Returning DataFrame with shape {final_df.shape}")
            return final_df  # EXPLICIT RETURN
        else:
            print("❌ No data extracted")
            return pd.DataFrame()  # EXPLICIT RETURN

    except Exception as e:
        print(f"❌ Extraction failed: {e}")
        import traceback
        traceback.print_exc()
        return pd.DataFrame()  # EXPLICIT RETURN
    finally:
        conn.close()
        print("🔧 Database connection closed")

def transform_customers(**context):
    """Transform the extracted customer data"""
    # Pull data from the extraction task
    customers_df = context['ti'].xcom_pull(task_ids='extract_customers')
    
    if customers_df.empty:
        print("❌ No data to transform")
        return pd.DataFrame()
    
    print(f"🔄 Starting transformation on {len(customers_df)} customers...")
    print(f"📊 Original data shape: {customers_df.shape}")
    
    # Make a copy to avoid modifying the original
    transformed_df = customers_df.copy()
    
    # ========== TRANSFORMATION LOGIC ==========
    
    # 1. CLEANING: Standardize text fields
    print("🧹 Cleaning text fields...")
    transformed_df['first_name'] = transformed_df['first_name'].str.title().str.strip()
    transformed_df['last_name'] = transformed_df['last_name'].str.title().str.strip()
    transformed_df['city'] = transformed_df['city'].str.title().str.strip()
    
    # 2. CLEANING: Standardize email (lowercase)
    transformed_df['email'] = transformed_df['email'].str.lower().str.strip()
    
    # 3. FILTERING: Remove records with missing critical data
    original_count = len(transformed_df)
    transformed_df = transformed_df.dropna(subset=['customer_id', 'email'])
    print(f"📊 Removed {original_count - len(transformed_df)} records with missing customer_id or email")
    
    # 4. FILTERING: Remove invalid emails
    original_count = len(transformed_df)
    transformed_df = transformed_df[transformed_df['email'].str.contains('@', na=False)]
    print(f"📊 Removed {original_count - len(transformed_df)} records with invalid emails")
    
    # 5. ENRICHING: Add new calculated columns
    print("✨ Adding new columns...")
    transformed_df['full_name'] = transformed_df['first_name'] + ' ' + transformed_df['last_name']
    
    # 6. ENRICHING: Add domain from email
    transformed_df['email_domain'] = transformed_df['email'].str.split('@').str[1]
    
    # 7. DEDUPLICATION: Remove duplicates based on customer_id (keep last occurrence)
    original_count = len(transformed_df)
    transformed_df = transformed_df.drop_duplicates(subset=['customer_id'], keep='last')
    print(f"🔍 Removed {original_count - len(transformed_df)} duplicate customer records")
    
    # ========== DATA QUALITY CHECKS ==========
    print("📋 Data Quality Report:")
    print(f"   - Total records: {len(transformed_df):,}")
    print(f"   - Null in customer_id: {transformed_df['customer_id'].isnull().sum()}")
    print(f"   - Null in email: {transformed_df['email'].isnull().sum()}")
    print(f"   - Unique customers: {transformed_df['customer_id'].nunique():,}")
    print(f"   - Final data shape: {transformed_df.shape}")
    
    # Show sample of transformed data
    print("🔍 Sample of transformed data:")
    print(transformed_df[['customer_id', 'first_name', 'last_name', 'email', 'city']].head(3))
    
    print("✅ Transformation completed successfully")
    return transformed_df

def load_customers(**context):
    # Pull from transform instead of extract
    customers_df = context['ti'].xcom_pull(task_ids='transform_customers')
    
    if customers_df.empty:
        print("❌ No data to load")
        return "No data loaded"
    
    print(f"🔄 Starting to load {len(customers_df)} transformed customers...")
    print(f"📊 Transformed DataFrame columns: {list(customers_df.columns)}")
    
    results = []
    
    # Load to PostgreSQL (existing)
    try:
        load_to_postgres(customers_df)
        results.append("PostgreSQL: Success")
    except Exception as e:
        print(f"❌ PostgreSQL load failed but continuing: {e}")
        results.append("PostgreSQL: Failed")
    
    # Load to Snowflake (new)
    try:
        load_to_snowflake(customers_df)
        results.append("Snowflake: Success")
    except Exception as e:
        print(f"❌ Snowflake load failed but continuing: {e}")
        results.append("Snowflake: Failed")
    
    return f"Load results: {', '.join(results)}"

def load_to_postgres(df):
    try:
        conn = connect_postgres_db()
        cur = conn.cursor()
        
        inserted_count = 0
        for _, row in df.iterrows():
            cur.execute("""
                INSERT INTO dim_customers (customer_id, first_name, last_name, email, city, full_name, email_domain)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (customer_id) DO UPDATE SET
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    email = EXCLUDED.email,
                    city = EXCLUDED.city,
                    full_name = EXCLUDED.full_name,
                    email_domain = EXCLUDED.email_domain,
                    loaded_at = CURRENT_TIMESTAMP
            """, (row['customer_id'], row['first_name'], row['last_name'], row['email'], 
                  row['city'], row['full_name'], row['email_domain']))
            if cur.rowcount > 0:
                inserted_count += 1
        
        conn.commit()
        cur.execute("SELECT COUNT(*) FROM dim_customers")
        total_count = cur.fetchone()[0]
        conn.close()
        print(f"📤 PostgreSQL: Inserted/Updated {inserted_count} customers. Total: {total_count}")
    except Exception as e:
        print(f"❌ PostgreSQL load failed: {e}")

def load_to_snowflake(df):
    ctx = connect_snowflake()
    if not ctx:
        print("❌ Skipping Snowflake load - connection failed")
        return
    
    try:
        cur = ctx.cursor()
        
        print(f"🔄 Loading {len(df)} transformed customers to Snowflake...")
        
        # Convert DataFrame to tuples (include new columns)
        data = [tuple(row) for row in df[['customer_id', 'first_name', 'last_name', 'email', 
                                        'city', 'full_name', 'email_domain']].values]
        
        # Use executemany for batch processing
        batch_size = 1000
        inserted_count = 0
        
        for i in range(0, len(data), batch_size):
            batch = data[i:i + batch_size]
            
            # Use parameterized query with executemany (include new columns)
            insert_query = """
                INSERT INTO DIM_CUSTOMERS (customer_id, first_name, last_name, email, city, full_name, email_domain)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """
            
            cur.executemany(insert_query, batch)
            inserted_count += len(batch)
            
            if (i // batch_size) % 10 == 0:
                print(f"📤 Snowflake: Loaded {inserted_count}/{len(df)} customers...")
        
        # Get final count
        cur.execute("SELECT COUNT(*) FROM DIM_CUSTOMERS")
        total_count = cur.fetchone()[0]
        ctx.close()
        
        print(f"❄️ Snowflake: Successfully loaded {inserted_count} transformed customers. Total: {total_count}")
        
    except Exception as e:
        print(f"❌ Snowflake load failed: {e}")

def verify_snowflake_data():
    """Verify data was loaded to Snowflake"""
    ctx = connect_snowflake()
    if not ctx:
        print("❌ Cannot verify - Snowflake connection failed")
        return
    
    try:
        cur = ctx.cursor()
        
        # Check count
        cur.execute("SELECT COUNT(*) FROM DIM_CUSTOMERS")
        count = cur.fetchone()[0]
        print(f"✅ Snowflake verification: {count:,} customers loaded")
        
        # Show sample
        cur.execute("SELECT customer_id, first_name, last_name, email, city FROM DIM_CUSTOMERS LIMIT 5")
        print("🔍 Sample records:")
        for row in cur.fetchall():
            print(f"   {row}")
            
        ctx.close()
        return f"Verified {count} customers"
        
    except Exception as e:
        print(f"❌ Verification failed: {e}")
        return "Verification failed"

with DAG(
    DAG_ID,
    default_args={'owner': 'data_engineer', 'retries': 1},
    description='ETL pipeline: Extract, Transform, Load to PostgreSQL + Snowflake',
    start_date=datetime(2024, 1, 1),
    schedule_interval='0 6 * * *',
    catchup=False
) as dag:

    start = DummyOperator(task_id='start')
    create = PythonOperator(task_id='create_tables', python_callable=create_tables)
    extract = PythonOperator(task_id='extract_customers', python_callable=extract_customers)
    
    # NEW TRANSFORMATION TASK
    transform = PythonOperator(
        task_id='transform_customers', 
        python_callable=transform_customers
    )
    
    load = PythonOperator(task_id='load_customers', python_callable=load_customers)
    verify = PythonOperator(task_id='verify_snowflake_data', python_callable=verify_snowflake_data)
    end = DummyOperator(task_id='end')

    # UPDATED WORKFLOW WITH TRANSFORMATION
    start >> create >> extract >> transform >> load >> verify >> end