# Quick Start Guide

## Prerequisites
- Windows 11 with WSL2 enabled
- Docker Desktop installed and running
- Python 3.8+ installed
- 16GB RAM recommended

## 🚀 One-Command Setup

```bash
python scripts/setup.py
```

This automated script will:
1. ✅ Start all Docker services (Cassandra, MySQL, Spark, Airflow, Grafana)
2. ✅ Install Python dependencies
3. ✅ Load sample data into Cassandra (Data Lake)
4. ✅ Load dimension tables into MySQL (Data Warehouse)
5. ✅ Display access URLs for all services

## 📋 Manual Setup (Alternative)

### Step 1: Start Services
```bash
docker-compose up -d
```

Wait 2-3 minutes for all services to initialize.

### Step 2: Install Python Dependencies
```bash
pip install cassandra-driver mysql-connector-python pandas time-uuid
```

### Step 3: Load Data

**Load Cassandra (Data Lake):**
```bash
python scripts/load_cassandra_data.py
```

**Load MySQL (Data Warehouse):**
```bash
python scripts/load_mysql_data.py
```

### Step 4: Run ETL Pipeline

**Option A: Using Airflow (Recommended)**
1. Open http://localhost:8080
2. Login: `admin` / `admin`
3. Enable the `recruitment_etl_pipeline` DAG
4. Trigger run manually

**Option B: Direct Spark Submit**
```bash
docker exec -it spark-master spark-submit \
  --packages com.datastax.spark:spark-cassandra-connector_2.12:3.1.0,mysql:mysql-connector-java:8.0.28 \
  /opt/spark-apps/jobs/etl_job.py
```

## 🌐 Service Access

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow UI | http://localhost:8080 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| Spark Master | http://localhost:8081 | No auth |
| MySQL | localhost:3306 | etl_user / etl_password |
| Cassandra | localhost:9042 | No auth |

## 🔍 Verify Setup

### Check Cassandra Data
```bash
docker exec -it cassandra cqlsh -e "SELECT COUNT(*) FROM recruiting_logs.tracking;"
```

### Check MySQL Data
```bash
docker exec -it mysql mysql -uetl_user -petl_password -e "SELECT COUNT(*) FROM recruitment_warehouse.dim_event;"
```

### View Logs
```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f spark-master
docker-compose logs -f airflow-scheduler
```

## 🛠️ Troubleshooting

### Services not starting
```bash
# Check Docker resources (16GB RAM recommended)
docker system df

# Restart services
docker-compose down
docker-compose up -d
```

### Cassandra connection timeout
```bash
# Wait longer - Cassandra takes ~60s to start
docker-compose logs cassandra

# Check health
docker exec -it cassandra cqlsh -e "describe cluster"
```

### Spark job fails
```bash
# Check Spark logs
docker-compose logs spark-master

# Verify Cassandra has data
docker exec -it cassandra cqlsh -e "SELECT COUNT(*) FROM recruiting_logs.tracking;"
```

## 🗂️ Project Structure

```
recruitment-flow-analytics/
├── docker-compose.yml          # Infrastructure definition
├── data/
│   ├── raw/
│   │   ├── Cassandra/          # tracking.csv, search.csv
│   │   └── MySQL/              # dimension CSVs
│   └── processed/              # Output location
├── src/
│   ├── airflow/dags/           # recruitment_etl_dag.py
│   ├── cassandra/              # schema.cql
│   ├── mysql/                  # init.sql
│   ├── spark/jobs/             # etl_job.py
│   └── grafana/                # dashboards
└── scripts/
    ├── setup.py                # Master setup script
    ├── load_cassandra_data.py  # Data loader
    └── load_mysql_data.py      # Data loader
```

## 📊 What Gets Created

### Data Lake (Cassandra)
- `recruiting_logs.tracking` - All user events (clicks, conversions, qualified/unqualified)

### Data Warehouse (MySQL)
- `dim_publisher` - Publisher information
- `dim_client` - Company/client details
- `dim_campaign` - Marketing campaigns
- `dim_group` - Campaign groups
- `dim_job` - Job postings
- `dim_event` - **Aggregated metrics** (created by ETL)

### ETL Output (dim_event)
Each record contains:
- Date and hour of events
- Job, campaign, group, publisher IDs
- Click counts
- Conversion counts
- Qualified/unqualified application counts
- Spend metrics

## 🎯 Next Steps

1. **Build Grafana Dashboards**
   - Click trends over time
   - Qualified vs unqualified funnel
   - Campaign ROI analysis

2. **Enhance ETL**
   - Add incremental processing
   - Implement data quality checks
   - Add ML model for applicant classification

3. **Deploy to Cloud**
   - AWS EC2 or DigitalOcean
   - Use same Docker Compose setup
   - Add HTTPS with CloudFlare

## 🆘 Need Help?

- Check logs: `docker-compose logs -f`
- Verify service health: `docker-compose ps`
- Restart everything: `docker-compose down && docker-compose up -d`
