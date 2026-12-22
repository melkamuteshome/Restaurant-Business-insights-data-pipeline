# Restaurant Business Insights
![SQL Server](https://img.shields.io/badge/SQL_Server-Database-CC2927)
![RDS](https://img.shields.io/badge/Amazon_RDS-Source-527FFF)
![Glue](https://img.shields.io/badge/AWS_Glue-ETL-8C4FFF)
![PySpark](https://img.shields.io/badge/PySpark-Processing-E25A1C)
![Athena](https://img.shields.io/badge/Athena-Analytics-4053D6)
![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B)

An end-to-end batch data engineering project for restaurant sales and customer analytics using AWS and Python.

## Architecture

```mermaid
flowchart TD
 A[Amazon RDS SQL Server] --> B[AWS Glue PySpark ETL]
 B --> C[Amazon S3 Parquet]
 C --> E[Amazon Athena]
 D[AWS Glue Data Catalog] --> E
 C -. Table locations .-> D
 E --> F[Streamlit Dashboard]
```

## Technology stack

- Amazon RDS for SQL Server: relational source and staging
- AWS Glue 5.0 and PySpark: batch transformations
- Amazon S3 and Parquet: analytical storage
- AWS Glue Data Catalog: table metadata
- Amazon Athena: serverless SQL analytics
- Python, PyAthena and Streamlit: interactive dashboard
- IAM and CloudWatch: access control and job monitoring

## Implementation

Source database: `restaurant_db`. The pipeline extracts restaurant data, transforms business metrics using PySpark, writes eight analytical datasets to S3, and exposes them through Athena database `restaurant_analytics_v2_db`. The final Glue job `restaurant-business-metrics-etl` succeeded on December 8, 2026, with two G.1X workers and an execution time of 3 minutes 22 seconds.

## Analytical datasets

| Table | Observed rows | Purpose |
|---|---:|---|
| sales_trends | 98,498 | Sales trends by period and aggregation level |
| sales_seasonality | 60,048 | Seasonal sales analysis |
| location_performance | 28 | Location performance records |
| discount_effectiveness | 601 | Discount data coverage and revenue analysis |
| customer_rfm | 20,174 | Customer segmentation |
| customer_daily_snapshot | 10,835,964 | Historical customer spending snapshots |
| customer_churn | 20,174 | Churn risk indicators |
| loyalty_performance | 2 | Loyalty performance comparison |

## Validated business results (USD)

| Metric | Value |
|---|---:|
| Total revenue | $1,778,729.14 |
| Total orders | 131,328 |
| Order lines | 203,518 |
| Identified customers | 20,174 |
| Average order value | $13.54 |
| Total historical CLV | $1,612,523.20 |
| Average historical CLV | $79.93 |
| Revenue without user ID | $166,205.94 |
| Unexplained revenue difference | $0.00 |

Revenue reconciliation: identified customer revenue ($1,612,523.20) plus revenue associated with missing or blank user IDs ($166,205.94) equals total revenue ($1,778,729.14). Source `ITEM_AMOUNT` reproduces the dashboard revenue; adding option amounts again would increase the total by $85,245.14. The pricing field definition should be confirmed before changing this measure.

## RFM segmentation

RFM uses recency, frequency and monetary measures, with a six-month frequency/monetary analysis window and a 30-day new-customer threshold. The revised segmentation prioritizes new customers and requires at least five orders for VIP eligibility alongside score criteria; loyal customers require at least two orders after higher-priority classifications. These are project-specific business rules, not universally validated thresholds.

| Segment | Customers | Average historical CLV |
|---|---:|---:|
| Regular Customers | 8,620 | $54.41 |
| Churn Risk | 8,070 | $49.81 |
| Loyal Customers | 1,868 | $126.85 |
| VIP | 1,165 | $425.50 |
| New Customers | 451 | $19.60 |

## Dashboard

Seven pages: Executive Overview, Sales Trends and Seasonality, Location Performance, Discount Effectiveness, Customer Lifetime Value and RFM, Customer Churn, and Loyalty Performance.

## Running locally

Prerequisites: Python, configured AWS credentials with least-privilege Athena/S3/Glue access, deployed analytical datasets and Athena tables, and an accessible query-results S3 prefix. Use the AWS region `us-east-1` for the demonstrated deployment.

From the repository root in PowerShell (assuming the existing requirements file contains the dashboard dependencies):

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pip install streamlit pyathena
cd restaurant-business-dashboard
python -m streamlit run app.py --server.address 127.0.0.1
```

Open http://localhost:8501 and enter the Athena workgroup (`primary` in the demonstration) and your own S3 query-results path. Never commit AWS credentials or database passwords.

## Validation and limitations

- Source and dashboard revenue and order counts agree; customer revenue reconciles exactly.
- Athena returned 20,174 unique customer keys and all five revised segments.
- All seven dashboard pages were observed loading; individual chart values and all metric definitions were not exhaustively independently audited.
- No discount, promotion or coupon columns were identified in the source metadata review. Discount effectiveness is unavailable, not evidence of zero discount impact.
- Historical CLV represents observed spending, not predicted future lifetime value.
- Churn risk is a rule-based classification, not confirmed customer departure.
- Cumulative snapshot metrics must not be summed across dates; overlapping sales rollups must not be combined.
- Twelve pricing anomalies were reported during source validation; their business interpretation remains a limitation.

## Security and cleanup

Exclude `.env`, credentials, raw customer records, private identifiers, database backups and sensitive logs from publication. Preserve sanitized code, validation summaries and screenshots. After demonstration, review RDS, Glue schedules, S3 storage and any project-specific networking resources; remove only resources no longer required and verify AWS billing. Retaining cloud data or snapshots may incur charges.

## Status

End-to-end implementation demonstrated successfully. Documentation is based on observed execution and validation results; repository contents, reproducibility from a clean environment, and GitHub publication remain to be verified.
