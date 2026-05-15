import requests
import pandas as pd
import json
from datetime import datetime
import os

def extract_weather_data(**context):
    """Extract weather data from Open-Meteo API"""
    
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": 11.56,
        "longitude": 104.92,
        "current_weather": "true",
        "hourly": "temperature_2m,relativehumidity_2m,windspeed_10m",
        "timezone": "Asia/Bangkok"
    }
    
    try:
        response = requests.get(url, params=params)
        response.raise_for_status()
        weather_data = response.json()
        
        # Save raw data
        raw_dir = '/opt/airflow/data/raw'
        os.makedirs(raw_dir, exist_ok=True)
        
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        raw_file = f'{raw_dir}/raw_weather_{timestamp}.json'
        
        with open(raw_file, 'w') as f:
            json.dump(weather_data, f)
        
        # Extract current weather
        current_weather = weather_data.get('current_weather', {})
        
        # Create DataFrame
        df = pd.DataFrame([{
            'temperature': current_weather.get('temperature'),
            'windspeed': current_weather.get('windspeed'),
            'winddirection': current_weather.get('winddirection'),
            'weathercode': current_weather.get('weathercode'),
            'time': current_weather.get('time'),
            'extracted_at': datetime.now().isoformat()
        }])
        
        # Save as CSV for Spark processing
        csv_file = f'{raw_dir}/raw_weather_{timestamp}.csv'
        df.to_csv(csv_file, index=False)
        
        # Push to XCom for next tasks
        context['task_instance'].xcom_push(key='raw_file_path', value=csv_file)
        context['task_instance'].xcom_push(key='timestamp', value=timestamp)
        
        print(f"Data extracted successfully: {csv_file}")
        return csv_file
        
    except Exception as e:
        print(f"Error extracting data: {str(e)}")
        raise

if __name__ == "__main__":
    extract_weather_data()