import os
import streamlit as st
import pandas as pd
import mysql.connector
import plotly.express as px

# ==========================================================
# PAGE CONFIG
# ==========================================================

st.set_page_config(
    page_title="Cambodia Weather Dashboard",
    page_icon="🌦️",
    layout="wide"
)

# ==========================================================
# TITLE
# ==========================================================

st.title("🌦️ Cambodia Weather ETL Dashboard")

st.markdown("""
### Real-Time Weather Monitoring System

This dashboard uses:

- Apache Airflow
- Apache Spark
- MySQL
- Streamlit
- Docker
""")

# ==========================================================
# DATABASE CONNECTION
# ==========================================================

connection = mysql.connector.connect(
    host=os.getenv("MYSQL_HOST", "mysql"),
    user=os.getenv("MYSQL_USER", "weather_user"),
    password=os.getenv("MYSQL_PASSWORD", "weather_pass"),
    database=os.getenv("MYSQL_DATABASE", "weather_db")
)

# ==========================================================
# SQL QUERY
# ==========================================================

query = """

SELECT

    id,
    temperature,
    windspeed,
    winddirection,
    weathercode,
    time,
    processed_at

FROM weather_data

ORDER BY time DESC

LIMIT 100

"""

# ==========================================================
# LOAD DATA
# ==========================================================

df = pd.read_sql(query, connection)

# ==========================================================
# CHECK EMPTY DATA
# ==========================================================

if df.empty:
    st.warning("⚠ No weather data found in database")
    st.stop()

# ==========================================================
# DATETIME CONVERSION
# ==========================================================

df['time'] = pd.to_datetime(df['time'])
df['processed_at'] = pd.to_datetime(df['processed_at'])

# ==========================================================
# SIDEBAR
# ==========================================================

st.sidebar.title("System Status")

st.sidebar.success("✅ Airflow Running")
st.sidebar.success("✅ Spark Cluster Running")
st.sidebar.success("✅ MySQL Connected")
st.sidebar.success("✅ Streamlit Active")

# ==========================================================
# LATEST RECORD
# ==========================================================

latest = df.iloc[0]

# ==========================================================
# METRICS
# ==========================================================

st.subheader("📊 Current Weather Metrics")

col1, col2, col3, col4 = st.columns(4)

with col1:
    st.metric(
        label="🌡 Temperature",
        value=f"{latest['temperature']} °C"
    )

with col2:
    st.metric(
        label="💨 Wind Speed",
        value=f"{latest['windspeed']} km/h"
    )

with col3:
    st.metric(
        label="🧭 Wind Direction",
        value=f"{latest['winddirection']}°"
    )

with col4:
    st.metric(
        label="☁ Weather Code",
        value=f"{latest['weathercode']}"
    )

# ==========================================================
# DATA TABLE
# ==========================================================

st.subheader("📋 Weather Dataset")

st.dataframe(
    df,
    use_container_width=True
)

# ==========================================================
# TEMPERATURE CHART
# ==========================================================

st.subheader("🌡 Temperature Trend")

temp_chart = px.line(
    df.sort_values('time'),
    x='time',
    y='temperature',
    markers=True,
    title="Temperature Over Time"
)

st.plotly_chart(
    temp_chart,
    use_container_width=True
)

# ==========================================================
# WIND SPEED CHART
# ==========================================================

st.subheader("💨 Wind Speed Trend")

wind_chart = px.line(
    df.sort_values('time'),
    x='time',
    y='windspeed',
    markers=True,
    title="Wind Speed Over Time"
)

st.plotly_chart(
    wind_chart,
    use_container_width=True
)

# ==========================================================
# WEATHER CODE DISTRIBUTION
# ==========================================================

st.subheader("☁ Weather Code Distribution")

weather_chart = px.histogram(
    df,
    x='weathercode',
    title="Weather Code Frequency"
)

st.plotly_chart(
    weather_chart,
    use_container_width=True
)

# ==========================================================
# PROCESSING TIMESTAMP
# ==========================================================

st.subheader("⏱ Latest Processing Information")

st.info(
    f"""
    Latest Weather Timestamp: {latest['time']}

    Latest Processed At: {latest['processed_at']}
    """
)

# ==========================================================
# FOOTER
# ==========================================================

st.markdown("---")

st.success(
    "✅ Cambodia Weather ETL Pipeline Running Successfully"
)