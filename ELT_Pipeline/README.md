# Air Quality Monitoring System - ELT Pipeline

## Table of Contents
- [Social and Environmental Justification](#social-and-environmental-justification)
- [Why ELT?](#why-elt)
- [System Architecture](#system-architecture)
- [Installation and Setup](#installation-and-setup)
- [Pipeline Execution](#pipeline-execution)
- [Dashboard and Analysis](#dashboard-and-analysis)
- [Project Structure](#project-structure)
- [Evidence](#evidence)

---

## Social and Environmental Justification

### What problem does this project address?

**Air pollution** is one of the greatest environmental and public health challenges worldwide. According to the WHO, 9 out of 10 people breathe air with high levels of pollutants, resulting in approximately 7 million premature deaths per year.

This project implements a continuous air quality monitoring system that:

- **Measures in real-time** pollutant levels (PM2.5, PM10, NO2, CO, O3)
- **Identifies critical zones** requiring priority intervention
- **Analyzes temporal patterns** to understand when pollution is most severe
- **Generates alerts** to protect vulnerable groups

### Who benefits?

1. **Citizens**: Information to make decisions about outdoor activities
2. **Health Sector**: Data to correlate with respiratory and cardiovascular diseases
3. **Authorities**: Evidence to formulate public policies (vehicle restrictions, low emission zones)
4. **Schools**: Decisions about student outdoor activities
5. **Urban Planning**: Identification of areas needing more green spaces
6. **Researchers**: Dataset for environmental and epidemiological studies

### Real Impact

- Reduction in exposure to dangerous pollutants
- Decrease in hospitalizations for respiratory diseases
- Improvement in urban quality of life
- Evidence-based policies

---

## Why ELT is Appropriate for this Dataset?

### Advantages of ELT over ETL in this context:

#### 1. **Preservation of Raw Data** 
- Sensors can fail or become miscalibrated
- We need the exact historical record for audits
- Allows retroactive recalibration if sensor problems are discovered

#### 2. **Evolving Transformations** 
- Air quality standards change (EPA updates indices)
- New pollutants can be added to the analysis
- AQI calculation algorithms can improve
- **With ELT**: We only re-run SQL transformations
- **With ETL**: We would have to reprocess all data from source

#### 3. **Continuous Data Growth** 
- 10 sensors × 24 hours × 365 days = 87,600 records/year
- Each sensor generates data every hour, indefinitely
- Dataset grows linearly over time
- ELT allows efficient incremental loading

#### 4. **Multiple Analysis Perspectives** 
- Public health needs daily aggregations
- Researchers need hourly data
- Urban planners need averages by zone
- **With ELT**: Each team creates their own transformations on the same raw data

#### 5. **Leveraging the Database** 
- Postgres excels at complex aggregations
- SQL push-down is more efficient than processing in Python
- Indexes optimize recurring queries

#### 6. **Audit and Compliance** 
- Raw data is the immutable "source of truth"
- Any analysis is reproducible
- Compliance with environmental regulations

---

##  System Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    APACHE AIRFLOW DAG                        │
│                   (ELT Orchestration)                        │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│  PHASE 1: EXTRACT (Extraction)                              │
│  ┌────────────────────────────────────────────────────┐     │
│  │  data_generator.py                                 │     │
│  │  • Simulates 10 sensors in different zones        │     │
│  │  • Generates hourly pollutant data                │     │
│  │  • Includes missing values (realism)              │     │
│  │  • Output: Temporary CSV                          │     │
│  └────────────────────────────────────────────────────┘     │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│  PHASE 2: LOAD RAW (Load without transformation)            │
│  ┌────────────────────────────────────────────────────┐     │
│  │  Table: raw_data_air_quality                      │     │
│  │  • Data EXACTLY as it comes                       │     │
│  │  • Includes NULL values                           │     │
│  │  • Includes sensors under maintenance             │     │
│  │  • Load timestamp                                 │     │
│  │  • NEVER modified                                 │     │
│  └────────────────────────────────────────────────────┘     │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│  PHASE 3: TRANSFORM (Transformation in DB)                  │
│  ┌────────────────────────────────────────────────────┐     │
│  │  SQL Transformations                               │     │
│  │  • NULL value cleaning (COALESCE)                 │     │
│  │  • Filtering active sensors                       │     │
│  │  • Aggregations by hour/zone                      │     │
│  │  • Air Quality Index calculation                  │     │
│  │  • Health recommendations                         │     │
│  │  • Data quality metrics                           │     │
│  └────────────────────────────────────────────────────┘     │
│                              │                               │
│                              ▼                               │
│  ┌────────────────────────────────────────────────────┐     │
│  │  Table: analytics_air_quality                     │     │
│  │  • Clean and aggregated data                      │     │
│  │  • Ready for analysis                             │     │
│  │  • Optimized with indexes                         │     │
│  └────────────────────────────────────────────────────┘     │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│  CONSUMPTION: Dashboard and Analysis                        │
│  ┌────────────────────────────────────────────────────┐     │
│  │  dashboard.ipynb                                   │     │
│  │  • Connects ONLY to analytics.csv                  │     │
│  │  • 4 interactive visualizations                   │     │
│  │  • Air quality KPIs                               │     │
│  │  • Insights and recommendations                   │     │
│  └────────────────────────────────────────────────────┘     │
└─────────────────────────────────────────────────────────────┘
```

### Implemented Technical Features:

####  Error Handling
- Automatic retries (2 attempts with 5 min delay)
- Try-catch in all Python functions
- Validation task at end of pipeline
- Detailed logging of each step

####  Scalability
- **Temporal partitioning**: Data aggregated by date/hour
- **DB Indexes**: Optimization on timestamp, sensor_id, zone
- **SQL Push-down**: Transformations in DB (more efficient)
- **Incremental loads**: Only processes new data
- **Parquet format**: Considered for analytics layer (easy migration)

####  Scheduling
- Automatic daily execution (`@daily`)
- Processes previous day's data
- No catchup (avoids overload)

---

##  Installation and Setup

### Prerequisites
- Docker and Docker Compose installed
- 4GB RAM minimum
- Port 8080 available

### Step 1: Clone the Repository
```bash
git clone https://github.com/your-username/air-quality-elt.git
cd air-quality-elt
```

### Step 2: Create Folder Structure
```bash
mkdir -p dags logs plugins data/raw data/analytics notebooks docs
```

### Step 4: Start Airflow
```bash
# On Linux/Mac
echo -e "AIRFLOW_UID=$(id -u)" > .env

# Start services
docker-compose up -d

# Verify everything is running
docker-compose ps
```

### Step 5: Access Airflow UI
1. Open browser at `http://localhost:8080`
2. Username: `airflow`
3. Password: `airflow`

### Step 6: Configure Postgres Connection
1. In Airflow UI, go to Admin > Connections
2. Search for `postgres_default`
3. Edit with these values:
   - Host: `postgres`
   - Schema: `airflow`
   - Login: `airflow`
   - Password: `airflow`
   - Port: `5432`

---

## Pipeline Execution

### Manual Execution (First Time)
1. In Airflow UI, find DAG `air_quality_elt_pipeline`
2. Activate the toggle (switch) to enable it
3. Click the button (Trigger DAG) to run manually

### Execution Monitoring
1. Click on DAG name
2. View Graph View to visualize flow
3. Click on each task to see logs

### Scheduled Execution
- DAG runs automatically **every day at midnight**
- Processes previous day's data
- No manual intervention required

### Verify Data in Database

```bash
# Connect to Postgres
docker exec -it <postgres_container_id> psql -U airflow

# View raw data
SELECT COUNT(*) FROM raw_data_air_quality;
SELECT * FROM raw_data_air_quality LIMIT 5;

# View analytics data
SELECT COUNT(*) FROM analytics_air_quality;
SELECT * FROM analytics_air_quality LIMIT 5;

# View distribution by zone
SELECT zone, AVG(avg_pm2_5) as avg_pm25
FROM analytics_air_quality
GROUP BY zone
ORDER BY avg_pm25 DESC;
```
---

## Evidence

### 1. DAG Running
![DAG Success](img/dag_graph.png)
*All tasks completed successfully*

### 2. Raw Table (Unmodified)
```sql
SELECT * FROM raw_data_air_quality LIMIT 5;
```
| timestamp | sensor_id | zone | pm2_5 | pm10 | no2 | status |
|-----------|-----------|------|-------|------|-----|--------|
| 2024-12-01 08:00:00 | SENSOR_001 | Downtown | NULL | 42.3 | 28.5 | active |
| 2024-12-01 08:00:00 | SENSOR_002 | Industrial | 52.1 | 89.2 | NULL | active |

*Note: NULL values are preserved as is*

![DAG Success](img/raw.png)

### 3. Analytics Table (Transformed)
```sql
SELECT * FROM analytics_air_quality LIMIT 3;
```
| date | hour | zone | avg_pm2_5 | air_quality_index | health_concern |
|------|------|------|-----------|-------------------|----------------|
| 2024-12-01 | 8 | Downtown | 35.2 | Moderate | Acceptable for most |
| 2024-12-01 | 8 | Industrial | 48.7 | Unhealthy for Sensitive | Limit outdoor activity |

*Note: Clean, aggregated and enriched data*

![DAG Success](img/analytics.png)

### 4. Dashboard
See `dashboard.ipynb` notebook for:

### Included Visualizations

#### Trend Chart by Zone
- PM2.5 time series for each zone
- Identifies patterns and problematic zones
- Reference lines for healthy limits

#### Air Quality Distribution
- Bar chart with AQI categories
- Colors according to EPA standard
- Shows percentage of time in each category

#### Hour/Zone Heatmap
- Identifies pollution peak hours
- Compares zones in same period
- Useful for urban planning

#### Multi-Pollutant
- Subplots with PM2.5, PM10, NO2, CO
- Identifies correlations
- Comprehensive air quality analysis

### Calculated KPIs

1. **Overall Average PM2.5**: General pollution indicator
2. **% Unhealthy Hours**: How much time air is dangerous
3. **Most Polluted Zone**: Intervention prioritization
4. **Data Quality**: Sensor system reliability

### Generated Insights

- Identification of critical zones requiring intervention
- Temporal patterns (peak hours)
- Specific recommendations for public policy
- Correlation with vehicle traffic
- Need for green areas

---

## Why ELT Was Ideal For This Project

### Summary of Applied Advantages:

1. **Raw Data Preserved**: `raw_data_air_quality` table never modified
2. **Flexible Transformations**: We can change AQI calculation without reloading data
3. **Scalability**: SQL aggregations are very efficient
4. **Audit**: Any analysis is reproducible from raw data
5. **Multiple Perspectives**: Different stakeholders can create their own views
6. **Continuous Growth**: System can handle years of historical data

### Comparison with ETL:

| Aspect | ETL | ELT (Implemented) |
|---------|-----|-------------------|
| Raw Data | Discarded |  Preserved |
| Logic Change | Reprocess all |  Re-run SQL |
| Audit | Difficult |  Easy |
| Scalability | Limited |  High |
| Flexibility | Low |  High |

---

##  Troubleshooting

### Problem: Airflow doesn't start
```bash
# View logs
docker-compose logs airflow-webserver
docker-compose logs airflow-scheduler

# Restart services
docker-compose down
docker-compose up -d
```

### Problem: DAG doesn't appear
```bash
# Check DAG errors
docker exec -it <scheduler_container> airflow dags list

# View scheduler logs
docker-compose logs airflow-scheduler | grep air_quality
```

### Problem: Postgres connection error
- Verify `postgres_default` connection is configured
- Host must be `postgres` (not `localhost`)

### Problem: Data not loading
```bash
# Verify tables
docker exec -it <postgres_container> psql -U airflow -c "\dt"

# View task logs
# In Airflow UI > DAG > Task > Log
```

---

## References

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [EPA Air Quality Index](https://www.airnow.gov/aqi/aqi-basics/)
- [WHO Air Pollution Data](https://www.who.int/health-topics/air-pollution)
- [ELT vs ETL Best Practices](https://www.snowflake.com/guides/elt-vs-etl)

---

## Author

**Your Name**
- GitHub: [@AnaPauR]
- Ana Paula Ramirez Romero

---

## Acknowledgments

- Synthetic data generated for educational purposes
- Inspired by real environmental monitoring systems

---