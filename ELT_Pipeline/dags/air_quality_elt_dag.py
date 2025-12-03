"""
Airflow DAG for Air Quality ELT Pipeline
Runs daily: Extract -> Load Raw -> Transform -> Load Analytics
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import pandas as pd
import sys
sys.path.insert(0, '/opt/airflow/dags')
from data_generator import generate_air_quality_data

# Default DAG configuration
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'air_quality_elt_pipeline',
    default_args=default_args,
    description='ELT pipeline for air quality analysis',
    schedule_interval='@daily',  # Run daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['elt', 'air_quality', 'environmental'],
)

# EXTRACT: Generate/obtain data
def extract_data(**context):
    """
    Extract air quality data
    In production, this would make a call to a real API
    """
    try:
        print(" Extracting air quality sensor data...")
        
        # Generate data from previous day
        end_date = datetime.now()
        start_date = end_date - timedelta(days=1)
        
        df = generate_air_quality_data(start_date, end_date, sensors=10)
        
        # Save temporarily
        temp_file = f'/tmp/air_quality_{datetime.now().strftime("%Y%m%d")}.csv'
        df.to_csv(temp_file, index=False)
        
        print(f" Data extracted: {len(df)} records")
        print(f" Saved at: {temp_file}")
        
        # Pass information to next task
        context['ti'].xcom_push(key='raw_file', value=temp_file)
        context['ti'].xcom_push(key='record_count', value=len(df))
        
        return temp_file
    except Exception as e:
        print(f" Error in extraction: {str(e)}")
        raise

# LOAD RAW: Load raw data without transformation
def load_raw_data(**context):
    """
    Load raw data to raw_data_air_quality table
    Does NOT perform any transformation
    """
    try:
        print(" Loading raw data to database...")
        
        # Get file from previous task
        raw_file = context['ti'].xcom_pull(key='raw_file', task_ids='extract_data')
        
        # Read CSV
        df = pd.read_csv(raw_file)
        
        # Connect to Postgres
        hook = PostgresHook(postgres_conn_id='postgres_default')
        engine = hook.get_sqlalchemy_engine()
        
        # Load data EXACTLY as they come (append mode)
        df.to_sql(
            'raw_data_air_quality',
            engine,
            if_exists='append',
            index=False,
            method='multi',
            chunksize=1000
        )
        
        print(f" {len(df)} records loaded to raw_data_air_quality")
        
        return len(df)
    except Exception as e:
        print(f" Error in raw load: {str(e)}")
        raise

# Task to create raw table if not exists
create_raw_table = PostgresOperator(
    task_id='create_raw_table',
    postgres_conn_id='postgres_default',
    sql="""
    CREATE TABLE IF NOT EXISTS raw_data_air_quality (
        timestamp TIMESTAMP,
        sensor_id VARCHAR(50),
        zone VARCHAR(50),
        pm2_5 FLOAT,
        pm10 FLOAT,
        no2 FLOAT,
        co FLOAT,
        o3 FLOAT,
        temperature FLOAT,
        humidity FLOAT,
        status VARCHAR(20),
        loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    
    CREATE INDEX IF NOT EXISTS idx_raw_timestamp ON raw_data_air_quality(timestamp);
    CREATE INDEX IF NOT EXISTS idx_raw_sensor ON raw_data_air_quality(sensor_id);
    """,
    dag=dag,
)

# Task to drop analytics table if exists
drop_analytics_table = PostgresOperator(
    task_id='drop_analytics_table',
    postgres_conn_id='postgres_default',
    sql="DROP TABLE IF EXISTS analytics_air_quality;",
    dag=dag,
)

# Task to create analytics table if not exists
create_analytics_table = PostgresOperator(
    task_id='create_analytics_table',
    postgres_conn_id='postgres_default',
    sql="""
    CREATE TABLE IF NOT EXISTS analytics_air_quality (
        date DATE,
        hour INT,
        zone VARCHAR(50),
        sensor_id VARCHAR(50),
        avg_pm2_5 FLOAT,
        avg_pm10 FLOAT,
        avg_no2 FLOAT,
        avg_co FLOAT,
        avg_o3 FLOAT,
        max_pm2_5 FLOAT,
        min_pm2_5 FLOAT,
        avg_temperature FLOAT,
        avg_humidity FLOAT,
        air_quality_index VARCHAR(50),
        health_concern VARCHAR(100),
        record_count INT,
        missing_data_pct FLOAT,
        processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    
    CREATE INDEX IF NOT EXISTS idx_analytics_date ON analytics_air_quality(date);
    CREATE INDEX IF NOT EXISTS idx_analytics_zone ON analytics_air_quality(zone);
    """,
    dag=dag,
)

# TRANSFORM: Transform data inside the database
transform_data = PostgresOperator(
    task_id='transform_data',
    postgres_conn_id='postgres_default',
    sql="""
    -- Clean analytics table before inserting new data
    DELETE FROM analytics_air_quality 
    WHERE date >= CURRENT_DATE - INTERVAL '1 day';
    
    -- Insert transformed data
    INSERT INTO analytics_air_quality (
        date,
        hour,
        zone,
        sensor_id,
        avg_pm2_5,
        avg_pm10,
        avg_no2,
        avg_co,
        avg_o3,
        max_pm2_5,
        min_pm2_5,
        avg_temperature,
        avg_humidity,
        air_quality_index,
        health_concern,
        record_count,
        missing_data_pct
    )
    SELECT 
        DATE(timestamp) as date,
        EXTRACT(HOUR FROM timestamp) as hour,
        zone,
        sensor_id,
        
        -- Averages (NULL value handling)
        AVG(COALESCE(pm2_5, 0)) as avg_pm2_5,
        AVG(pm10) as avg_pm10,
        AVG(COALESCE(no2, 0)) as avg_no2,
        AVG(co) as avg_co,
        AVG(o3) as avg_o3,
        
        -- Maximum and minimum
        MAX(pm2_5) as max_pm2_5,
        MIN(pm2_5) as min_pm2_5,
        
        -- Weather conditions
        AVG(temperature) as avg_temperature,
        AVG(humidity) as avg_humidity,
        
        -- Air quality index (based on PM2.5)
        CASE 
            WHEN AVG(COALESCE(pm2_5, 0)) <= 12 THEN 'Good'
            WHEN AVG(COALESCE(pm2_5, 0)) <= 35.4 THEN 'Moderate'
            WHEN AVG(COALESCE(pm2_5, 0)) <= 55.4 THEN 'Unhealthy for Sensitive'
            WHEN AVG(COALESCE(pm2_5, 0)) <= 150.4 THEN 'Unhealthy'
            WHEN AVG(COALESCE(pm2_5, 0)) <= 250.4 THEN 'Very Unhealthy'
            ELSE 'Hazardous'
        END as air_quality_index,
        
        -- Health recommendation
        CASE 
            WHEN AVG(COALESCE(pm2_5, 0)) <= 12 THEN 'Air quality is satisfactory'
            WHEN AVG(COALESCE(pm2_5, 0)) <= 35.4 THEN 'Acceptable for most'
            WHEN AVG(COALESCE(pm2_5, 0)) <= 55.4 THEN 'Sensitive groups should limit outdoor activity'
            WHEN AVG(COALESCE(pm2_5, 0)) <= 150.4 THEN 'Everyone should limit outdoor activity'
            ELSE 'Health alert: everyone may experience serious health effects'
        END as health_concern,
        
        -- Data quality metrics
        COUNT(*) as record_count,
        ROUND(100.0 * SUM(CASE WHEN pm2_5 IS NULL THEN 1 ELSE 0 END) / COUNT(*), 2) as missing_data_pct
        
    FROM raw_data_air_quality
    WHERE timestamp >= CURRENT_DATE - INTERVAL '1 day'
        AND status = 'active'  -- Only active sensors
    GROUP BY DATE(timestamp), EXTRACT(HOUR FROM timestamp), zone, sensor_id
    HAVING COUNT(*) > 0;
    """,
    dag=dag,
)

# Data validation task
def validate_data(**context):
    """
    Validate that data was loaded correctly
    """
    try:
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        # Check count in raw
        raw_count = hook.get_first(
            "SELECT COUNT(*) FROM raw_data_air_quality WHERE DATE(timestamp) >= CURRENT_DATE - INTERVAL '1 day'"
        )[0]
        
        # Check count in analytics
        analytics_count = hook.get_first(
            "SELECT COUNT(*) FROM analytics_air_quality WHERE date >= CURRENT_DATE - INTERVAL '1 day'"
        )[0]
        
        print(f" Validation:")
        print(f"   Raw data: {raw_count} records")
        print(f"   Analytics: {analytics_count} aggregated records")
        
        if analytics_count == 0:
            raise ValueError("⚠️ No data generated in analytics!")
        
        print(" Validation successful")
        return True
    except Exception as e:
        print(f" Error in validation: {str(e)}")
        raise

# Define Python tasks
extract_task = PythonOperator(
    task_id='extract_data',
    python_callable=extract_data,
    dag=dag,
)

load_raw_task = PythonOperator(
    task_id='load_raw_data',
    python_callable=load_raw_data,
    dag=dag,
)

validate_task = PythonOperator(
    task_id='validate_data',
    python_callable=validate_data,
    dag=dag,
)

# Define execution order (ELT Pipeline)
create_raw_table >> drop_analytics_table >> create_analytics_table >> extract_task >> load_raw_task >> transform_data >> validate_task