# 🌦️ Cambodia Weather ETL Pipeline

A distributed data engineering project that extracts real-time weather data from the Open-Meteo API, transforms the data using Apache Spark, orchestrates workflows with Apache Airflow, stores processed data in MySQL, and visualizes analytics using Streamlit.

---

# 📌 Project Overview

This project demonstrates a complete ETL (Extract, Transform, Load) pipeline architecture using modern data engineering tools and distributed system concepts.

The pipeline automatically:

- Extracts weather data from a public REST API
- Processes and transforms data using Apache Spark
- Loads transformed data into MySQL
- Displays analytics through a Streamlit dashboard
- Automates workflows using Apache Airflow
- Runs all services inside Docker containers

---

# 🏗️ System Architecture

```text
                 ┌─────────────────────┐
                 │   Open-Meteo API    │
                 └──────────┬──────────┘
                            │
                            ▼
                 ┌─────────────────────┐
                 │   Apache Airflow    │
                 │  Workflow Scheduler │
                 └──────────┬──────────┘
                            │
          ┌─────────────────┴─────────────────┐
          │                                   │
          ▼                                   ▼
┌───────────────────┐             ┌────────────────────┐
│ Python Extraction │             │ Spark Transformation│
│    extract task   │             │ Distributed ETL Job │
└─────────┬─────────┘             └─────────┬──────────┘
          │                                 │
          ▼                                 ▼
   Raw Weather CSV                 Processed Weather Data
                                             │
                                             ▼
                                  ┌────────────────────┐
                                  │   MySQL Database   │
                                  └─────────┬──────────┘
                                            │
                                            ▼
                                  ┌────────────────────┐
                                  │ Streamlit Dashboard│
                                  └────────────────────┘
```

---

# 🚀 Technologies Used

| Technology | Purpose |
|---|---|
| Apache Airflow | Workflow orchestration and scheduling |
| Apache Spark | Distributed data transformation |
| PostgreSQL | Airflow metadata database |
| MySQL | Store processed weather data |
| Streamlit | Dashboard visualization |
| Docker | Containerization |
| Python | ETL scripting and API integration |

---

# 📂 Project Structure

```bash
cambodia_weather_etl/
│
├── dags/
│   └── weather_etl_dag.py
│
├── scripts/
│   ├── extract_weather.py
│   ├── spark_transform.py
│   └── load_to_mysql.py
│
├── data/
│   ├── raw/
│   └── processed/
│
├── logs/
│
├── streamlit/
│   ├── app.py
│   └── Dockerfile
│
├── docker-compose.yml
├── requirements.txt
├── .gitignore
└── README.md
```

---

# ⚙️ ETL Workflow

## 1️⃣ Extract Phase

The extract task:

- Sends HTTP requests to the Open-Meteo REST API
- Retrieves current weather data
- Saves raw weather data into CSV format

API endpoint:

```python
https://api.open-meteo.com/v1/forecast
```

Example extracted fields:

- temperature
- windspeed
- winddirection
- weathercode
- timestamp

---

## 2️⃣ Transform Phase

Apache Spark processes the raw weather data.

Spark performs:

- schema creation
- column transformation
- timestamp formatting
- distributed DataFrame processing

Spark session configuration:

```python
spark = SparkSession.builder \
    .appName("WeatherETL") \
    .config("spark.master", "spark://spark-master:7077") \
    .getOrCreate()
```

The transformed data is stored inside:

```text
data/processed/
```

---

## 3️⃣ Load Phase

Processed weather data is loaded into MySQL.

The load process:

- reads processed CSV files
- inserts transformed rows into MySQL
- supports dashboard analytics

---

## 4️⃣ Visualization Phase

Streamlit dashboard displays:

- latest weather data
- weather trends
- weather analytics
- dashboard metrics

Dashboard URL:

```text
http://localhost:8502
```

---

# 🔄 Airflow Workflow

Airflow orchestrates the ETL pipeline using DAGs.

Pipeline sequence:

```text
extract_task
      ↓
transform_task
      ↓
load_task
```

The scheduler automatically executes the workflow every 30 minutes.

---

# 🧠 Distributed System Concepts

This project demonstrates distributed data engineering architecture.

| Concept | Implementation |
|---|---|
| Distributed Processing | Apache Spark |
| Workflow Scheduler | Apache Airflow |
| Cluster Architecture | Spark Master / Worker |
| Parallel Processing | Spark Tasks |
| Service Isolation | Docker Containers |
| ETL Automation | Airflow DAG |
| Dashboard Analytics | Streamlit |

---

# ⚡ Spark Cluster Architecture

The Spark cluster consists of:

## Spark Master

Responsible for:

- cluster management
- task scheduling
- resource allocation
- worker coordination

Spark Master UI:

```text
http://localhost:8083
```

---

## Spark Worker

Responsible for:

- executing Spark tasks
- processing partitions
- distributed computation

---

# 📦 Docker Container Architecture

Each service runs independently inside Docker containers.

Containers used:

| Container | Purpose |
|---|---|
| airflow-webserver | Airflow UI |
| airflow-scheduler | DAG scheduling |
| postgres | Airflow metadata database |
| spark-master | Spark cluster manager |
| spark-worker | Spark executor worker |
| streamlit | Dashboard service |

This architecture simulates a distributed system environment.

---

# 🌐 REST API vs Streaming

This project currently uses a REST API architecture.

Current flow:

```text
Airflow Scheduler
      ↓
Request Weather API
      ↓
Receive Latest Weather Data
```

This is considered:

```text
Near Real-Time ETL
```

NOT true streaming.

True streaming systems typically use:

- Apache Kafka
- Spark Structured Streaming
- Apache Flink

for continuous event ingestion.

---

# 📡 API Source

Weather data source:

https://open-meteo.com/

API endpoint:

```python
https://api.open-meteo.com/v1/forecast
```

---

# 🐳 Run Project Using Docker

## Start All Services

```bash
docker compose up -d
```

---

## Stop Services

```bash
docker compose down
```

---

# 🌐 Service Ports

| Service | URL |
|---|---|
| Airflow UI | http://localhost:8082 |
| Spark Master UI | http://localhost:8083 |
| Streamlit Dashboard | http://localhost:8502 |
| PostgreSQL | localhost:5433 |

---

# 🔑 Airflow Login

| Username | Password |
|---|---|
| admin | admin |

---

# 🛠️ Setup Instructions

## 1️⃣ Clone Repository

```bash
git clone https://github.com/YOUR_USERNAME/cambodia_weather_etl.git
```

---

## 2️⃣ Navigate to Project

```bash
cd cambodia_weather_etl
```

---

## 3️⃣ Start Docker Services

```bash
docker compose up -d
```

---

## 4️⃣ Open Airflow

```text
http://localhost:8082
```

---

## 5️⃣ Trigger DAG

Run DAG:

```text
weather_etl
```

---

## 6️⃣ Open Dashboard

```text
http://localhost:8502
```

---

# 📸 Screenshots

## Airflow DAG

Add screenshot here.

---

## Spark Cluster

Add screenshot here.

---

## Streamlit Dashboard

Add screenshot here.

---

# 📊 Example Workflow Execution

```text
Weather API
    ↓
Airflow Extract Task
    ↓
Raw CSV Generated
    ↓
Spark Transformation
    ↓
Processed Data
    ↓
Load into MySQL
    ↓
Streamlit Dashboard Updates
```

---

# 🧪 Learning Outcomes

This project demonstrates understanding of:

- ETL pipeline architecture
- Distributed systems
- Spark cluster processing
- Workflow orchestration
- REST API integration
- Docker containerization
- Real-time data engineering concepts
- Dashboard analytics

---

# ⚠️ Current Limitations

Current weather data volume is small because the API returns periodic weather updates.

The project architecture is scalable and can later integrate:

- Kafka streaming
- large-scale datasets
- multi-city weather ingestion
- real-time streaming pipelines

---

# 🔮 Future Improvements

Possible future enhancements:

- Apache Kafka integration
- Spark Structured Streaming
- Real-time streaming dashboard
- Machine learning weather prediction
- Cloud deployment
- Historical weather analytics

---

# 👨‍💻 Author

Cambodia Weather ETL Pipeline Project

Developed for learning Data Engineering, Distributed Systems, and ETL Architecture.
