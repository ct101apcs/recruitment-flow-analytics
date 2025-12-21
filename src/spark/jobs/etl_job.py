"""
ETL Pipeline: Cassandra (Data Lake) → Spark → MySQL (Data Warehouse)
Processes recruitment tracking events and aggregates metrics by hour

Author: Recruitment Analytics Team
Date: 2025-12-14
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    udf, col, date_format, hour, count, sum as spark_sum, 
    avg, round as spark_round, coalesce, lit
)
from pyspark.sql.types import StringType, TimestampType
import time_uuid
from uuid import UUID
import os
import sys
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration
CASSANDRA_HOST = os.getenv('CASSANDRA_HOST', 'cassandra')
CASSANDRA_PORT = os.getenv('CASSANDRA_PORT', '9042')
CASSANDRA_KEYSPACE = 'recruiting_logs'

MYSQL_HOST = os.getenv('MYSQL_HOST', 'mysql')
MYSQL_PORT = os.getenv('MYSQL_PORT', '3306')
MYSQL_DATABASE = 'recruitment_warehouse'
MYSQL_USER = os.getenv('MYSQL_USER', 'etl_user')
MYSQL_PASSWORD = os.getenv('MYSQL_PASSWORD', 'etl_password')

MYSQL_URL = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}"
MYSQL_DRIVER = "com.mysql.cj.jdbc.Driver"


def create_spark_session():
    """Initialize Spark session with Cassandra connector"""
    logger.info("Creating Spark session...")
    
    spark = SparkSession.builder \
        .appName("RecruitmentETL") \
        .config("spark.cassandra.connection.host", CASSANDRA_HOST) \
        .config("spark.cassandra.connection.port", CASSANDRA_PORT) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    logger.info("✅ Spark session created")
    return spark


def convert_timeuuid_to_timestamp(df):
    """Convert Cassandra TimeUUID to readable timestamp"""
    logger.info("Converting TimeUUID to timestamp...")
    
    @udf(returnType=TimestampType())
    def timeuuid_to_timestamp(uuid_str):
        """Convert TimeUUID string to timestamp"""
        if uuid_str is None:
            return None
        try:
            return time_uuid.TimeUUID(bytes=UUID(uuid_str).bytes).get_datetime()
        except Exception as e:
            logger.warning(f"Error converting UUID {uuid_str}: {e}")
            return None
    
    df_with_ts = df.withColumn('ts', timeuuid_to_timestamp(col('create_time')))
    logger.info(f"✅ Converted {df_with_ts.count()} rows")
    return df_with_ts


def read_cassandra_tracking(spark):
    """Read tracking events from Cassandra"""
    logger.info("Reading tracking data from Cassandra...")
    
    try:
        df = spark.read \
            .format("org.apache.spark.sql.cassandra") \
            .options(table='tracking', keyspace=CASSANDRA_KEYSPACE) \
            .load()
        
        logger.info(f"✅ Read {df.count()} raw tracking events")
        return df
        
    except Exception as e:
        logger.error(f"❌ Failed to read from Cassandra: {e}")
        raise


def clean_tracking_data(df):
    """Filter and clean tracking data"""
    logger.info("Cleaning tracking data...")
    
    # Select relevant columns
    df_clean = df.select(
        'create_time', 'job_id', 'custom_track', 'bid', 
        'campaign_id', 'group_id', 'publisher_id'
    )
    
    # Filter null values
    df_clean = df_clean.filter(
        col('job_id').isNotNull() & 
        col('custom_track').isNotNull()
    )
    
    logger.info(f"✅ Cleaned to {df_clean.count()} valid events")
    return df_clean


def aggregate_click_events(df):
    """Aggregate click events by date, hour, and dimensions"""
    logger.info("Aggregating click events...")
    
    click_df = df.filter(col('custom_track') == 'click')
    
    click_agg = click_df.groupBy(
        date_format(col('ts'), 'yyyy-MM-dd').alias('date'),
        hour(col('ts')).alias('hour'),
        'job_id', 'publisher_id', 'campaign_id', 'group_id'
    ).agg(
        spark_round(avg('bid'), 2).alias('bid_set'),
        spark_sum('bid').alias('spend_hour'),
        count('*').alias('clicks')
    ).filter(col('date').isNotNull())
    
    logger.info(f"✅ Aggregated {click_agg.count()} click records")
    return click_agg


def aggregate_conversion_events(df):
    """Aggregate conversion events"""
    logger.info("Aggregating conversion events...")
    
    conversion_df = df.filter(col('custom_track') == 'conversion')
    
    conversion_agg = conversion_df.groupBy(
        date_format(col('ts'), 'yyyy-MM-dd').alias('date'),
        hour(col('ts')).alias('hour'),
        'job_id', 'publisher_id', 'campaign_id', 'group_id'
    ).agg(
        count('*').alias('conversion')
    ).filter(col('date').isNotNull())
    
    logger.info(f"✅ Aggregated {conversion_agg.count()} conversion records")
    return conversion_agg


def aggregate_qualified_events(df):
    """Aggregate qualified applicant events"""
    logger.info("Aggregating qualified events...")
    
    qualified_df = df.filter(col('custom_track') == 'qualified')
    
    qualified_agg = qualified_df.groupBy(
        date_format(col('ts'), 'yyyy-MM-dd').alias('date'),
        hour(col('ts')).alias('hour'),
        'job_id', 'publisher_id', 'campaign_id', 'group_id'
    ).agg(
        count('*').alias('qualified')
    ).filter(col('date').isNotNull())
    
    logger.info(f"✅ Aggregated {qualified_agg.count()} qualified records")
    return qualified_agg


def aggregate_unqualified_events(df):
    """Aggregate unqualified applicant events"""
    logger.info("Aggregating unqualified events...")
    
    unqualified_df = df.filter(col('custom_track') == 'unqualified')
    
    unqualified_agg = unqualified_df.groupBy(
        date_format(col('ts'), 'yyyy-MM-dd').alias('date'),
        hour(col('ts')).alias('hour'),
        'job_id', 'publisher_id', 'campaign_id', 'group_id'
    ).agg(
        count('*').alias('unqualified')
    ).filter(col('date').isNotNull())
    
    logger.info(f"✅ Aggregated {unqualified_agg.count()} unqualified records")
    return unqualified_agg


def join_all_metrics(click_df, conversion_df, qualified_df, unqualified_df):
    """Full outer join all metric tables"""
    logger.info("Joining all metrics...")
    
    join_keys = ['date', 'hour', 'job_id', 'publisher_id', 'campaign_id', 'group_id']
    
    result = click_df.join(conversion_df, on=join_keys, how='full') \
        .join(qualified_df, on=join_keys, how='full') \
        .join(unqualified_df, on=join_keys, how='full')
    
    # Fill nulls with 0 for metric columns
    result = result.fillna({
        'clicks': 0,
        'conversion': 0,
        'qualified': 0,
        'unqualified': 0,
        'bid_set': 0.0,
        'spend_hour': 0.0
    })
    
    # Rename columns to match MySQL schema
    result = result.withColumnRenamed('date', 'dates') \
        .withColumnRenamed('hour', 'hours') \
        .withColumnRenamed('qualified', 'qualified_application') \
        .withColumnRenamed('unqualified', 'disqualified_application')
    
    logger.info(f"✅ Final result: {result.count()} records")
    return result


def enrich_with_company_id(spark, result_df):
    """Join with job table to get company_id"""
    logger.info("Enriching with company_id from MySQL...")
    
    try:
        # Read job dimension from MySQL
        job_df = spark.read \
            .format("jdbc") \
            .option("url", MYSQL_URL) \
            .option("driver", MYSQL_DRIVER) \
            .option("dbtable", "dim_job") \
            .option("user", MYSQL_USER) \
            .option("password", MYSQL_PASSWORD) \
            .load() \
            .select('job_id', 'company_id')
        
        # Join to get company_id
        enriched = result_df.join(job_df, on='job_id', how='left')
        
        logger.info("✅ Enriched with company_id")
        return enriched
        
    except Exception as e:
        logger.warning(f"⚠️  Could not enrich with company_id: {e}")
        # Add null company_id column if join fails
        return result_df.withColumn('company_id', lit(None).cast('int'))


def write_to_mysql(df, table_name, mode='append'):
    """Write DataFrame to MySQL warehouse"""
    logger.info(f"Writing to MySQL table: {table_name}...")
    
    try:
        df.write \
            .format("jdbc") \
            .option("url", MYSQL_URL) \
            .option("driver", MYSQL_DRIVER) \
            .option("dbtable", table_name) \
            .option("user", MYSQL_USER) \
            .option("password", MYSQL_PASSWORD) \
            .mode(mode) \
            .save()
        
        logger.info(f"✅ Successfully wrote {df.count()} rows to {table_name}")
        
    except Exception as e:
        logger.error(f"❌ Failed to write to MySQL: {e}")
        raise


def main():
    """Main ETL pipeline execution"""
    logger.info("=" * 60)
    logger.info("🚀 Starting Recruitment ETL Pipeline")
    logger.info("=" * 60)
    
    try:
        # 1. Create Spark session
        spark = create_spark_session()
        
        # 2. Read from Cassandra
        raw_df = read_cassandra_tracking(spark)
        
        # 3. Convert TimeUUID to timestamp
        df_with_ts = convert_timeuuid_to_timestamp(raw_df)
        
        # 4. Clean data
        clean_df = clean_tracking_data(df_with_ts)
        
        # 5. Aggregate metrics
        click_agg = aggregate_click_events(clean_df)
        conversion_agg = aggregate_conversion_events(clean_df)
        qualified_agg = aggregate_qualified_events(clean_df)
        unqualified_agg = aggregate_unqualified_events(clean_df)
        
        # 6. Join all metrics
        final_result = join_all_metrics(click_agg, conversion_agg, qualified_agg, unqualified_agg)
        
        # 7. Enrich with company_id
        enriched_result = enrich_with_company_id(spark, final_result)
        
        # 8. Write to MySQL
        write_to_mysql(enriched_result, 'dim_event', mode='append')
        
        logger.info("=" * 60)
        logger.info("✅ ETL Pipeline completed successfully!")
        logger.info("=" * 60)
        
        # Show sample
        logger.info("\n📊 Sample output:")
        enriched_result.show(5, truncate=False)
        
        spark.stop()
        return 0
        
    except Exception as e:
        logger.error(f"❌ ETL Pipeline failed: {e}")
        import traceback
        traceback.print_exc()
        return 1


if __name__ == '__main__':
    sys.exit(main())
