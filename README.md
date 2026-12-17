
# Batch 16 Python Task 3

## Multi-Source Pharma Data Wrangling

### Created By
Aakarshana R

### Objective

Develop an automated Python pipeline to integrate
pharmaceutical order data, drug pricing information,
and field sales adjustments.

### Technologies Used

- Python
- Pandas
- NumPy
- PostgreSQL
- SQLAlchemy
- Psycopg2
- ConfigParser
- Pathlib
- Logging
- Git and GitHub

### Input Datasets

1. erp_pharmacy_orders.csv
2. field_sales_adjustments.csv
3. drug_pricing_master.csv

### Implementation

Part A:
Configuration, logging, database connectivity
and schema initialization.

Part B:
String standardization, deduplication and
row-level quarantine.

Part C:
Multi-source joins, field overrides, rebate capping,
cold-chain fee calculation and revenue classification.

Part D:
Territory-wise performance aggregation.

Part E:
Transactional and idempotent database persistence.

### Setup Instructions

Install dependencies:

    python -m pip install -r requirements.txt

Copy config/settings.example.ini to config/settings.ini
and update the PostgreSQL credentials.

Execute the pipeline:

    python src/wrangle_pharma_sales.py

### Target Tables

- wrangled_specialty_sales
- quarantine_rejected_orders
- territory_performance_summary

### Expected Results

- Original ERP records: 9
- Duplicate records removed: 1
- Quarantined records: 3
- Cancelled records excluded: 1
- Final billable orders: 4
- Territory summaries: 3
- Total vials sold: 50
- Total net revenue: 27105.00

### Logging

The pipeline maintains a common log file and a
timestamped execution log using the project folder name.

Example:

    logs/wrangling_run.log
    logs/batch16-pharma-wrangling_20261217_145600.log

Execution messages are also displayed in the terminal.

### Idempotency

All three target tables are truncated and reloaded
within a single database transaction.

Repeated execution does not create duplicate records.

### Business Benefits

- Improved data quality
- Automated data reconciliation
- Accurate commercial revenue calculations
- Regulatory rebate compliance
- Territory-wise performance analysis
- Reduced manual intervention
