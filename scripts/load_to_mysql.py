import pandas as pd
import mysql.connector
from mysql.connector import Error
from sqlalchemy import create_engine
import os
import sys
from datetime import datetime

sys.path.append('/opt/airflow')
from config.db_config import DB_CONFIG, DATABASE_URL

def load_to_mysql(**context):
    """Load transformed data to MySQL database"""
    
    # Get processed file path from XCom
    task_instance = context['task_instance']
    input_file = task_instance.xcom_pull(key='processed_file_path', task_ids='transform_task')
    
    try:
        # Read transformed data
        df = pd.read_csv(input_file)
        
        # Create database connection
        engine = create_engine(DATABASE_URL)
        
        # Load to weather_data table
        df.to_sql('weather_data', engine, if_exists='append', index=False)
        
        # Calculate summary statistics
        summary_df = pd.DataFrame([{
            'avg_temperature': df['temperature'].mean(),
            'max_temperature': df['temperature'].max(),
            'min_temperature': df['temperature'].min(),
            'avg_windspeed': df['windspeed'].mean(),
            'record_count': len(df),
            'summary_date': datetime.now().date()
        }])
        
        # Load summary to weather_summary table
        summary_df.to_sql('weather_summary', engine, if_exists='append', index=False)
        
        print(f"Successfully loaded {len(df)} records to MySQL")
        print(f"Summary statistics:")
        print(f"  Average Temperature: {df['temperature'].mean():.2f}°C")
        print(f"  Max Temperature: {df['temperature'].max():.2f}°C")
        print(f"  Min Temperature: {df['temperature'].min():.2f}°C")
        print(f"  Average Windspeed: {df['windspeed'].mean():.2f} km/h")
        
        engine.dispose()
        
        return True
        
    except Exception as e:
        print(f"Error loading to MySQL: {str(e)}")
        raise

def check_mysql_connection():
    """Test MySQL connection"""
    try:
        connection = mysql.connector.connect(**DB_CONFIG)
        if connection.is_connected():
            print("Successfully connected to MySQL")
            cursor = connection.cursor()
            cursor.execute("SELECT COUNT(*) FROM weather_data")
            count = cursor.fetchone()[0]
            print(f"Total records in weather_data: {count}")
            cursor.close()
            connection.close()
        return True
    except Error as e:
        print(f"Error connecting to MySQL: {e}")
        return False