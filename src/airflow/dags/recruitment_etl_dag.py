"""
Airflow DAG: Recruitment Analytics ETL Pipeline
Orchestrates data loading and processing workflow

Schedule: Runs hourly to process new tracking events
Dependencies: Cassandra, MySQL, Spark
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
import logging

logger = logging.getLogger(__name__)

# Default arguments
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

# DAG definition
dag = DAG(
    'recruitment_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline for recruitment analytics',
    schedule_interval='@hourly',  # Run every hour
    catchup=False,
    tags=['etl', 'recruitment', 'analytics'],
)


def check_cassandra_health():
    """Check if Cassandra is healthy and has data"""
    from cassandra.cluster import Cluster
    import os
    
    logger.info("Checking Cassandra health...")
    
    try:
        cluster = Cluster(
            [os.getenv('CASSANDRA_HOST', 'cassandra')],
            port=int(os.getenv('CASSANDRA_PORT', 9042))
        )
        session = cluster.connect('recruiting_logs')
        
        # Check if tracking table exists and has data
        result = session.execute("SELECT COUNT(*) FROM tracking")
        count = result.one()[0]
        
        logger.info(f"✅ Cassandra healthy. Tracking table has {count} rows")
        
        if count == 0:
            logger.warning("⚠️  Tracking table is empty")
        
        cluster.shutdown()
        return True
        
    except Exception as e:
        logger.error(f"❌ Cassandra health check failed: {e}")
        raise


def check_mysql_health():
    """Check if MySQL is healthy and has dimension data"""
    import mysql.connector
    import os
    
    logger.info("Checking MySQL health...")
    
    try:
        conn = mysql.connector.connect(
            host=os.getenv('MYSQL_HOST', 'mysql'),
            port=int(os.getenv('MYSQL_PORT', 3306)),
            user=os.getenv('MYSQL_USER', 'etl_user'),
            password=os.getenv('MYSQL_PASSWORD', 'etl_password'),
            database='recruitment_warehouse'
        )
        
        cursor = conn.cursor()
        
        # Check key dimension tables
        tables = ['dim_job', 'dim_campaign', 'dim_client']
        for table in tables:
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            count = cursor.fetchone()[0]
            logger.info(f"   {table}: {count} rows")
        
        cursor.close()
        conn.close()
        
        logger.info("✅ MySQL healthy")
        return True
        
    except Exception as e:
        logger.error(f"❌ MySQL health check failed: {e}")
        raise


def validate_etl_results():
    """Validate that ETL produced expected results"""
    import mysql.connector
    import os
    
    logger.info("Validating ETL results...")
    
    try:
        conn = mysql.connector.connect(
            host=os.getenv('MYSQL_HOST', 'mysql'),
            port=int(os.getenv('MYSQL_PORT', 3306)),
            user=os.getenv('MYSQL_USER', 'etl_user'),
            password=os.getenv('MYSQL_PASSWORD', 'etl_password'),
            database='recruitment_warehouse'
        )
        
        cursor = conn.cursor()
        
        # Check dim_event table
        cursor.execute("SELECT COUNT(*) FROM dim_event")
        total_rows = cursor.fetchone()[0]
        
        cursor.execute("""
            SELECT 
                SUM(clicks) as total_clicks,
                SUM(qualified_application) as total_qualified,
                SUM(disqualified_application) as total_disqualified,
                SUM(conversion) as total_conversions
            FROM dim_event
        """)
        metrics = cursor.fetchone()
        
        logger.info(f"✅ ETL Validation Results:")
        logger.info(f"   Total fact records: {total_rows}")
        logger.info(f"   Total clicks: {metrics[0]}")
        logger.info(f"   Qualified applications: {metrics[1]}")
        logger.info(f"   Disqualified applications: {metrics[2]}")
        logger.info(f"   Conversions: {metrics[3]}")
        
        cursor.close()
        conn.close()
        
        if total_rows == 0:
            raise ValueError("No data in dim_event table after ETL")
        
        return True
        
    except Exception as e:
        logger.error(f"❌ ETL validation failed: {e}")
        raise


# Task 1: Health Checks
with TaskGroup('health_checks', dag=dag) as health_checks:
    
    check_cassandra = PythonOperator(
        task_id='check_cassandra',
        python_callable=check_cassandra_health,
    )
    
    check_mysql = PythonOperator(
        task_id='check_mysql',
        python_callable=check_mysql_health,
    )


# Task 2: Run Spark ETL Job (using docker exec)
spark_etl = BashOperator(
    task_id='spark_etl_job',
    bash_command="""
    docker exec spark-master spark-submit \
      --packages com.datastax.spark:spark-cassandra-connector_2.12:3.1.0,mysql:mysql-connector-java:8.0.28 \
      /opt/spark-apps/jobs/etl_job.py
    """,
    dag=dag,
)


# Task 3: Validate Results
validate = PythonOperator(
    task_id='validate_results',
    python_callable=validate_etl_results,
    dag=dag,
)


# Task 4: Success Notification
success_notification = BashOperator(
    task_id='success_notification',
    bash_command='echo "✅ ETL Pipeline completed successfully at $(date)"',
    dag=dag,
)


# Define task dependencies
health_checks >> spark_etl >> validate >> success_notification
