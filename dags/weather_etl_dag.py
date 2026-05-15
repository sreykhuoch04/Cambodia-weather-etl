from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
import mysql.connector
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG(
    'cambodia_weather_etl',
    default_args=default_args,
    description='ETL pipeline for Cambodia weather data',
    schedule_interval='*/30 * * * *',
    catchup=False,
    tags=['weather', 'cambodia']
)

def extract_weather_data(**context):
    """Extract weather data from API"""

    url = "https://api.open-meteo.com/v1/forecast"

    params = {
        "latitude": 11.56,
        "longitude": 104.92,
        "current_weather": "true"
    }

    response = requests.get(url, params=params)
    response.raise_for_status()

    data = response.json()

    current_weather = data.get('current_weather', {})

    # Convert UTC time to Cambodia time (UTC+7)
    utc_time = pd.to_datetime(current_weather.get('time'))
    cambodia_time = utc_time + timedelta(hours=7)

    df = pd.DataFrame([{
        'temperature': current_weather.get('temperature'),
        'windspeed': current_weather.get('windspeed'),
        'winddirection': current_weather.get('winddirection'),
        'weathercode': current_weather.get('weathercode'),
        'time': cambodia_time.strftime('%Y-%m-%d %H:%M:%S')
    }])

    os.makedirs('/opt/airflow/data/raw', exist_ok=True)

    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')

    file_path = f'/opt/airflow/data/raw/weather_{timestamp}.csv'

    df.to_csv(file_path, index=False)

    context['task_instance'].xcom_push(
        key='data_file',
        value=file_path
    )

    return file_path


def transform_weather_data(**context):
    """Transform weather data"""

    file_path = context['task_instance'].xcom_pull(
        key='data_file',
        task_ids='extract_task'
    )

    df = pd.read_csv(file_path)

    # Clean data
    df['temperature'] = df['temperature'].round(2)
    df['windspeed'] = df['windspeed'].round(2)
    df['winddirection'] = df['winddirection'].round(0)

    # Add weather condition
    def get_condition(code):

        if code == 0:
            return 'Clear sky'

        elif code < 50:
            return 'Partly cloudy'

        elif code < 70:
            return 'Rain'

        else:
            return 'Storm'

    df['weather_condition'] = df['weathercode'].apply(get_condition)

    os.makedirs('/opt/airflow/data/processed', exist_ok=True)

    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')

    output_file = f'/opt/airflow/data/processed/processed_weather_{timestamp}.csv'

    df.to_csv(output_file, index=False)

    context['task_instance'].xcom_push(
        key='processed_file',
        value=output_file
    )

    return output_file


def load_to_mysql(**context):
    """Load data to MySQL"""

    file_path = context['task_instance'].xcom_pull(
        key='processed_file',
        task_ids='transform_task'
    )

    df = pd.read_csv(file_path)

    connection = mysql.connector.connect(
        host='mysql',
        port=3306,
        user='root',
        password='19062004@khuoch',
        database='weather_db'
    )

    cursor = connection.cursor()

    for _, row in df.iterrows():

        # INSERT IGNORE skips duplicate timestamps
        cursor.execute("""
            INSERT IGNORE INTO weather_data
            (temperature, windspeed, winddirection, weathercode, time)
            VALUES (%s, %s, %s, %s, %s)
        """, (
            float(row['temperature']),
            float(row['windspeed']),
            float(row['winddirection']),
            int(row['weathercode']),
            row['time']
        ))

    connection.commit()

    cursor.close()
    connection.close()

    print(f"✅ Loaded {len(df)} records to MySQL")

    return True


# Tasks
extract_task = PythonOperator(
    task_id='extract_task',
    python_callable=extract_weather_data,
    provide_context=True,
    dag=dag
)

transform_task = PythonOperator(
    task_id='transform_task',
    python_callable=transform_weather_data,
    provide_context=True,
    dag=dag
)

load_task = PythonOperator(
    task_id='load_task',
    python_callable=load_to_mysql,
    provide_context=True,
    dag=dag
)

# Task dependencies
extract_task >> transform_task >> load_task