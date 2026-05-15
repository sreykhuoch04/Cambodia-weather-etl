from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, round, lit, to_timestamp
from pyspark.sql.types import StructType, StructField, FloatType, IntegerType, StringType, TimestampType
import os
from datetime import datetime

def transform_weather_data(**context):
    """Transform weather data using PySpark"""
    
    # Get file path from XCom
    task_instance = context['task_instance']
    input_file = task_instance.xcom_pull(key='raw_file_path', task_ids='extract_task')
    timestamp = task_instance.xcom_pull(key='timestamp', task_ids='extract_task')
    
    # Initialize Spark session
    spark = SparkSession.builder \
        .appName("WeatherETL") \
        .config("spark.master", "spark://spark-master:7077") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    try:
        # Read raw data
        df = spark.read.option("header", "true").csv(input_file)
        
        # Data cleaning and transformation
        df_cleaned = df \
            .withColumn("temperature", round(col("temperature").cast("float"), 2)) \
            .withColumn("windspeed", round(col("windspeed").cast("float"), 2)) \
            .withColumn("winddirection", round(col("winddirection").cast("float"), 2)) \
            .withColumn("weathercode", col("weathercode").cast("int")) \
            .withColumn("time", to_timestamp(col("time"))) \
            .withColumn("processed_at", lit(datetime.now().isoformat()))
        
        # Add weather condition description
        df_transformed = df_cleaned \
            .withColumn("weather_condition",
                when(col("weathercode") == 0, "Clear sky")
                .when(col("weathercode").between(1, 3), "Partly cloudy")
                .when(col("weathercode").between(45, 48), "Fog")
                .when(col("weathercode").between(51, 67), "Rain")
                .when(col("weathercode").between(71, 77), "Snow")
                .when(col("weathercode").between(80, 99), "Thunderstorm")
                .otherwise("Unknown"))
        
        # Remove duplicates if any
        df_final = df_transformed.dropDuplicates(["time"])
        
        # Save processed data
        processed_dir = '/opt/airflow/data/processed'
        os.makedirs(processed_dir, exist_ok=True)
        
        output_file = f'{processed_dir}/processed_weather_{timestamp}.parquet'
        df_final.write.mode("overwrite").parquet(output_file)
        
        # Also save as CSV for easy viewing
        csv_output = f'{processed_dir}/processed_weather_{timestamp}.csv'
        df_final.toPandas().to_csv(csv_output, index=False)
        
        # Show sample
        print("Transformed data sample:")
        df_final.show(5)
        
        spark.stop()
        
        # Push to XCom for load task
        task_instance.xcom_push(key='processed_file_path', value=csv_output)
        
        return csv_output
        
    except Exception as e:
        spark.stop()
        print(f"Error transforming data: {str(e)}")
        raise