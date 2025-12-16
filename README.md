# DataFlowX - Production-Ready ETL Pipeline

[![Python](https://img.shields.io/badge/Python-3.9%2B-blue)](https://www.python.org/)
[![Pandas](https://img.shields.io/badge/Pandas-2.1.4-green)](https://pandas.pydata.org/)
[![License](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A production-ready ETL (Extract, Transform, Load) pipeline built with Python, demonstrating enterprise-grade data engineering practices including robust error handling, comprehensive logging, and automated data quality validation.

**Author:** Pratichee_31 | **Date:** December 2025  
**Built for:** Business Intelligence Intern Application - WeWork

---

## Project Overview

DataFlowX is a complete, standalone ETL pipeline that processes messy sales data and produces clean, validated output. This project simulates real-world data engineering challenges including:

- **Data Quality Issues**: Handling nulls, duplicates, type mismatches, and outliers
- **Script Maintenance**: Debugging and fixing automated data workflows
- **Production Standards**: Enterprise-grade logging, error handling, and validation
- **Business Intelligence**: Generating insights from raw transactional data

---

## Architecture

```
DataFlowX Pipeline Architecture

┌─────────────────┐
│  Mock Data Gen  │  (Generates messy CSV with intentional errors)
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│    EXTRACT      │  Read raw CSV file
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   TRANSFORM     │  Clean, validate, calculate metrics
│                 │  • Remove duplicates
│                 │  • Fix nulls & types
│                 │  • Standardize dates
│                 │  • Calculate Total Revenue
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│    VALIDATE     │  Data quality checks
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│      LOAD       │  SQLite DB + Clean CSV
└─────────────────┘
```

---

## Project Structure

```
data-flowX-main/
│
├── src/
│   ├── generate_data.py      # Mock data generator (intentionally messy)
│   └── etl_pipeline.py        # Main ETL script (Extract → Transform → Load)
│
├── data/                      # Generated data files (created on first run)
│   ├── raw_sales_data.csv     # Messy input data
│   ├── clean_sales_data.csv   # Cleaned output data
│   └── sales_data.db          # SQLite database
│
├── pipeline.log               # Enterprise-grade logs
├── requirements.txt           # Python dependencies
└── README.md                  # This file
```

---

## Quick Start

### Prerequisites

- **Python 3.9 or higher**
- **pip** (Python package manager)

### Installation

1. **Clone the repository:**
   ```bash
   git clone https://github.com/phoenixdev-512/data-flowX-main
   cd data-flowX-main
   ```

2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

### Running the Pipeline

#### Step 1: Generate Mock Data
```bash
python src/generate_data.py
```
**Output:** Creates `data/raw_sales_data.csv` with 1,050 records (including duplicates and errors)

#### Step 2: Run the ETL Pipeline
```bash
python src/etl_pipeline.py
```
**Output:** 
- Clean data in `data/clean_sales_data.csv`
- SQLite database at `data/sales_data.db`
- Detailed logs in `pipeline.log`

---

## Sample Output

### Pipeline Execution Logs (pipeline.log)
```
2025-12-16 10:30:15 - __main__ - INFO - ================================================================================
2025-12-16 10:30:15 - __main__ - INFO - ETL PIPELINE EXECUTION STARTED
2025-12-16 10:30:15 - __main__ - INFO - Timestamp: 2025-12-16 10:30:15
2025-12-16 10:30:15 - __main__ - INFO - ================================================================================
2025-12-16 10:30:15 - __main__ - INFO - [EXTRACT] Reading data from data/raw_sales_data.csv
2025-12-16 10:30:15 - __main__ - INFO - [EXTRACT] Successfully loaded 1050 records
2025-12-16 10:30:15 - __main__ - WARNING - [EXTRACT] Detected 142 null values in raw data
2025-12-16 10:30:15 - __main__ - INFO - [TRANSFORM] Starting data transformation
2025-12-16 10:30:15 - __main__ - WARNING - [TRANSFORM] Removed 50 duplicate records
2025-12-16 10:30:15 - __main__ - WARNING - [TRANSFORM] Filled 38 missing customer names
2025-12-16 10:30:15 - __main__ - WARNING - [TRANSFORM] Found 15 invalid quantity values, setting to 1
2025-12-16 10:30:15 - __main__ - WARNING - [TRANSFORM] Removing 12 records with negative prices
2025-12-16 10:30:15 - __main__ - INFO - [TRANSFORM] Added 'total_revenue' column
2025-12-16 10:30:15 - __main__ - INFO - [TRANSFORM] Transformation complete: 1050 -> 978 records
2025-12-16 10:30:15 - __main__ - INFO - [VALIDATE] ✓ All validation checks passed
2025-12-16 10:30:16 - __main__ - INFO - [LOAD] Successfully loaded 978 records to database
2025-12-16 10:30:16 - __main__ - INFO - ================================================================================
2025-12-16 10:30:16 - __main__ - INFO - ETL PIPELINE EXECUTION COMPLETED
2025-12-16 10:30:16 - __main__ - INFO - Execution time: 0.87 seconds
2025-12-16 10:30:16 - __main__ - INFO - 
2025-12-16 10:30:16 - __main__ - INFO - PIPELINE STATISTICS:
2025-12-16 10:30:16 - __main__ - INFO -   - Records Input:       1050
2025-12-16 10:30:16 - __main__ - INFO -   - Duplicates Removed:  50
2025-12-16 10:30:16 - __main__ - INFO -   - Nulls Fixed:         142
2025-12-16 10:30:16 - __main__ - INFO -   - Invalid Records:     22
2025-12-16 10:30:16 - __main__ - INFO -   - Records Output:      978
2025-12-16 10:30:16 - __main__ - INFO -   - Data Quality Score:  93.1%
2025-12-16 10:30:16 - __main__ - INFO - 
2025-12-16 10:30:16 - __main__ - INFO - Validation Status: PASSED ✓
```

### Data Transformation Example

**Before (Raw Data):**
```csv
order_id,order_date,customer_name,quantity,unit_price,region
ORD-000123,12/15/2024,John Doe,N/A,99.99,North
ORD-000124,2024-01-10,,5,-25.00,South
ORD-000125,2023-06-20,Jane Smith,3,150.00,
ORD-000123,12/15/2024,John Doe,N/A,99.99,North  # Duplicate
```

**After (Clean Data):**
```csv
order_id,order_date,customer_name,quantity,unit_price,region,total_revenue
ORD-000123,2024-12-15,John Doe,1,99.99,North,99.99
ORD-000125,2023-06-20,Jane Smith,3,150.00,Unknown,450.00
```

---

## Key Features

### 1. **Enterprise-Grade Logging**
- No `print()` statements – all output via Python's `logging` module
- Structured logs with timestamps, severity levels, and contextual information
- Logs written to both file (`pipeline.log`) and console

### 2. **Robust Error Handling**
- Try-except blocks throughout the codebase
- Graceful degradation – pipeline continues when possible
- Detailed error messages with stack traces for debugging

### 3. **Data Quality Management**
- **Duplicate Detection**: Removes duplicate records based on `order_id`
- **Null Handling**: Fills missing values with sensible defaults
- **Type Validation**: Coerces invalid types (e.g., "N/A" → 1 for quantity)
- **Range Checks**: Removes negative prices and extreme outliers
- **Date Standardization**: Converts multiple date formats to `YYYY-MM-DD`

### 4. **Data Validation**
- Checks for nulls in critical columns
- Validates positive values for prices and quantities
- Ensures no duplicate order IDs
- Verifies reasonable date ranges

### 5. **Derived Metrics**
- Calculates `total_revenue = quantity × unit_price`
- Rounds values to 2 decimal places for financial accuracy

---

## Technologies Used

| Technology | Purpose |
|------------|---------|
| **Python 3.9+** | Core programming language |
| **Pandas** | Data manipulation and transformation |
| **Faker** | Generate realistic mock data |
| **SQLite** | Local database storage |
| **Logging** | Enterprise-grade logging |
| **NumPy** | Numerical operations |

---

## Results & Impact

### Data Quality Metrics (Typical Run)

| Metric | Value |
|--------|-------|
| Input Records | 1,050 |
| Duplicates Removed | 50 (4.8%) |
| Nulls Fixed | 142 |
| Invalid Records Dropped | 22 (2.1%) |
| **Clean Output Records** | **978** |
| **Data Quality Score** | **93.1%** |

### Business Value
- **Automated Data Cleaning**: Saves 2-3 hours of manual work per run
- **Error Detection**: Identifies and fixes data quality issues proactively
- **Audit Trail**: Complete log history for compliance and debugging
- **Scalability**: Handles datasets from 100 to 100,000+ records

---

## Testing

Run the pipeline end-to-end to verify functionality:

```bash
# Generate fresh data
python src/generate_data.py

# Run pipeline
python src/etl_pipeline.py

# Check logs
cat pipeline.log

# Query the database
sqlite3 data/sales_data.db "SELECT COUNT(*) FROM sales_data;"
sqlite3 data/sales_data.db "SELECT region, SUM(total_revenue) FROM sales_data GROUP BY region;"
```

---

## Future Enhancements

- [ ] Add PostgreSQL support for production deployments
- [ ] Implement Apache Airflow orchestration for scheduling
- [ ] Add unit tests with pytest
- [ ] Create data quality dashboard with Plotly/Streamlit
- [ ] Add email alerts for pipeline failures
- [ ] Implement incremental loading for large datasets

---

## About the Developer

**Pratichee_31** - Business Intelligence Intern Candidate  
Passionate about building reliable data pipelines that turn messy data into actionable insights.

**Skills Demonstrated:**
- Python & SQL proficiency
- Data cleaning and validation
- ETL pipeline development
- Error handling and debugging
- Enterprise logging practices
- Documentation and maintainability

---

## License

MIT License - Feel free to use this project as a template for your own ETL pipelines.

---

## Contact

For questions about this project, please reach out via [GitHub Issues](https://github.com/phoenixdev-512/data-flowX-main/issues).

---

If you find this project useful, please consider giving it a star on GitHub.
