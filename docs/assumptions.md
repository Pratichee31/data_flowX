# DataFlowX - Learning Notes (Student Project)

**Author:** Phoenix  
**Project Type:** Personal learning project for data engineering skills

This document explains how I built this project and what I learned.

## What This Project Does

This is a simple ETL (Extract-Transform-Load) pipeline that:
1. **Generates** fake sensor data (temperature, humidity)
2. **Validates** the data (checks for errors)
3. **Loads** clean data into a PostgreSQL database

It runs automatically every hour using Apache Airflow.

## Technologies I Learned

### 1. Apache Airflow
- **What it is**: A tool for scheduling and monitoring workflows
- **Why I used it**: To automatically run my pipeline every hour
- **What I learned**: How to create DAGs (workflows), define task dependencies, and handle failures

### 2. Python & Pandas
- **What I used**: Pandas for data validation and manipulation
- **Why**: It's the standard tool for working with data in Python
- **What I learned**: How to check for null values, validate ranges, and clean data

### 3. PostgreSQL
- **What it is**: A relational database (like MySQL)
- **Why I used it**: To store the processed data
- **What I learned**: How to create tables, insert data, and write SQL queries

### 4. Docker
- **What it is**: Containerization platform
- **Why I used it**: To package everything so it runs anywhere
- **What I learned**: How to use docker-compose to run multiple services

## Interview Questions & Answers

### Q: "Why did you build this project?"

**A**: "I wanted to learn data engineering fundamentals - specifically how to build an automated data pipeline. I learned about ETL, workflow orchestration with Airflow, data validation, and working with databases."

### Q: "What does your pipeline do?"

**A**: "It's a simple ETL pipeline. Every hour, it generates sample sensor data (like temperature and humidity readings), validates the data to check for errors, and then saves the clean data to a PostgreSQL database. I can see the whole process in the Airflow UI."

### Q: "How do you validate the data?"

**A**: "I use Pandas to check three main things:
1. **Missing values** - Are all required fields present?
2. **Range checks** - Is temperature between -40°C and 85°C? (sensor operating range)
3. **Data types** - Are numbers actually numbers?

If validation fails, the pipeline logs the errors and continues with the valid records."

### Q: "What happens if something fails?"

**A**: "Airflow automatically retries failed tasks up to 2 times with a 2-minute delay between retries. I can see all failures in the Airflow UI and manually re-run tasks if needed. All errors are logged for debugging."

### Q: "How did you learn all this?"

**A**: "I followed online tutorials for Airflow and Pandas, read the official documentation, and built this project step by step. I started with a simple version and gradually added features like validation and error handling."

## What's in Each File

### `airflow/dags/simple_etl_dag.py`
- Main workflow file
- Defines 4 tasks: generate → validate → save → summary
- Each task is a Python function

### `docker-compose.yml`
- Defines all services (Airflow, PostgreSQL)
- Configuration for running everything locally

### `init-db.sql`
- Creates the database table
- Runs automatically when PostgreSQL starts

### `Makefile`
- Easy commands like `make up` and `make down`
- Shortcuts so I don't have to type long docker commands

## How It Works (Simple Explanation)

```
1. Airflow Scheduler
   └─> Checks every minute: "Is it time to run?"
       └─> At the top of each hour: "Yes! Run the pipeline"
           
2. Pipeline Runs
   Task 1: Generate 100 sensor readings (CSV file)
   Task 2: Validate data (check for errors)
   Task 3: Save to PostgreSQL (only valid records)
   Task 4: Print summary

3. View Results
   - Airflow UI: See task status (green = success, red = failed)
   - Database: Query with SQL to see the data
```

## Challenges I Faced

1. **Learning Airflow**: Understanding DAGs and task dependencies took time
2. **Docker Setup**: Getting all the services to talk to each other
3. **Data Validation**: Deciding what checks to implement

## What I'd Add Next

- Email notifications when pipeline completes
- Data visualization dashboard
- More complex validation rules
- Real data source (API) instead of fake data
- Add more data sources (weather, sales, etc.)

## Resources I Used

- Apache Airflow documentation
- Pandas documentation
- Docker documentation
- PostgreSQL tutorials
- YouTube tutorials on ETL pipelines
