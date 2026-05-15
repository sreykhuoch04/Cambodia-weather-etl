CREATE DATABASE IF NOT EXISTS airflow_db;
CREATE DATABASE IF NOT EXISTS weather_db;

CREATE USER IF NOT EXISTS 'weather_user'@'%' IDENTIFIED BY 'weather_pass';
GRANT ALL PRIVILEGES ON weather_db.* TO 'weather_user'@'%';

USE weather_db;

CREATE TABLE IF NOT EXISTS weather_data (
    id INT AUTO_INCREMENT PRIMARY KEY,
    temperature FLOAT,
    windspeed FLOAT,
    winddirection FLOAT,
    weathercode INT,
    time TIMESTAMP,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY unique_weather_time (time)
);

CREATE TABLE IF NOT EXISTS weather_summary (
    id INT AUTO_INCREMENT PRIMARY KEY,
    avg_temperature FLOAT,
    max_temperature FLOAT,
    min_temperature FLOAT,
    avg_windspeed FLOAT,
    record_count INT,
    summary_date DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

GRANT ALL PRIVILEGES ON airflow_db.* TO 'airflow'@'%';
GRANT ALL PRIVILEGES ON weather_db.* TO 'airflow'@'%';

FLUSH PRIVILEGES;