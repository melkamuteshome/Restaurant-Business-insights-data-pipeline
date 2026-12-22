# Restaurant Business Insights

![SQL Server](https://img.shields.io/badge/SQL_Server-Database-CC2927)
![RDS](https://img.shields.io/badge/Amazon_RDS-Source-527FFF)
![Glue](https://img.shields.io/badge/AWS_Glue-ETL-8C4FFF)
![PySpark](https://img.shields.io/badge/PySpark-Processing-E25A1C)
![Athena](https://img.shields.io/badge/Athena-Analytics-4053D6)
![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B)

## Project Overview

This AWS batch pipeline turns **131,328 restaurant orders** from SQL Server into eight analytical datasets for a seven-page Streamlit dashboard. It supports sales comparisons across locations, seasonal demand analysis, and customer segmentation.

A central reporting challenge was keeping sales totals accurate when orders lacked customer IDs. The pipeline includes those orders in revenue reporting while limiting customer segmentation to identified customers. That distinction accounts for **$166,205.94** in sales and reconciles dashboard revenue to the source with **$0.00 unexplained**.

## Key Project Metrics

| Metric | Observed result |
|---|---:|
| Total revenue | $1,778,729.14 |
| Orders | 131,328 |
| Order lines | 203,518 |
| Average order value | $13.54 |
| Identified customers | 20,174 |
| Daily customer snapshot rows | 10,835,964 |
| Analytical datasets | 8 |
| Dashboard pages | 7 |

## Business Questions

- How do sales vary by location, period, and season?
- Which customers buy frequently, spend the most, or show signs of inactivity?
- How much revenue can be attributed to identified customers?
- Does the source capture enough information to evaluate discounts?

## Data Architecture

The platform follows a cloud-based batch processing architecture that integrates relational data extraction, distributed transformation, analytical storage, serverless SQL processing, and interactive business intelligence.

```mermaid
flowchart TD
    A["Amazon RDS - SQL Server"]
    B["AWS Glue - PySpark ETL"]
    C["Amazon S3 - Parquet Storage"]
    D["AWS Glue Data Catalog"]
    E["Amazon Athena - SQL Analytics"]
    F["Streamlit - Interactive Dashboard"]

    A --> B --> C
    C --> E
    C -.-> D
    D --> E
    E --> F

    B --> Q["Data Quality & Reconciliation"]
    B -.-> M["Amazon CloudWatch"]
    I["AWS IAM - Access Control"] -.-> B
    I -.-> E

    F --> G["Sales & Revenue Analytics"]
    F --> H["Customer Segmentation & Churn"]
    F --> J["Location & Loyalty Analytics"]

    classDef source fill:#4285F4,color:#fff,stroke:#174EA6
    classDef aws fill:#FF9900,color:#000,stroke:#D97706
    classDef storage fill:#3F8624,color:#fff,stroke:#276419
    classDef catalog fill:#8C4FFF,color:#fff,stroke:#6030B5
    classDef analytics fill:#4053D6,color:#fff,stroke:#283A9E
    classDef dashboard fill:#FF4B4B,color:#fff,stroke:#CC3333
    classDef quality fill:#00897B,color:#fff,stroke:#00695C
    classDef operations fill:#24292E,color:#fff,stroke:#111827
    classDef business fill:#FFD700,color:#000,stroke:#D4A900

    class A source
    class B aws
    class C storage
    class D catalog
    class E analytics
    class F dashboard
    class Q quality
    class M,I operations
    class G,H,J business
```

### Architectural Design

- **Data Source:** Amazon RDS for SQL Server provides relational transaction and customer data.
- **Distributed Processing:** AWS Glue and PySpark transform source records into eight analytical datasets.
- **Analytical Storage:** Amazon S3 stores transformed datasets in Apache Parquet format.
- **Metadata Management:** AWS Glue Data Catalog maintains table definitions and storage locations.
- **Query Layer:** Amazon Athena enables serverless SQL analysis.
- **Data Quality:** Revenue reconciliation and business rule validation support reporting accuracy.
- **Monitoring & Security:** Amazon CloudWatch and AWS IAM support operational visibility and access control.
- **Business Intelligence:** Streamlit delivers seven interactive dashboard pages for business analysis.

---

## Pipeline Design

| Stage | Technology | Role |
|---|---|---|
| Source | Amazon RDS for SQL Server | Stores relational source and staging data in `restaurant_db`. |
| Batch transformation | AWS Glue 5.0, PySpark | Computes sales, location, and customer metrics. |
| Storage | Amazon S3, Apache Parquet | Stores analytical outputs separately from the transactional database. |
| Metadata | AWS Glue Data Catalog | Maps table definitions to S3 locations. |
| SQL analytics | Amazon Athena | Queries the eight datasets in `restaurant_analytics_v2_db`. |
| Dashboard | Python, PyAthena, Streamlit | Presents sales and customer metrics across seven pages. |
| Operations | AWS IAM, CloudWatch | Controls access and monitors job execution. |

**Recorded execution.** On December 8, 2026, the Glue job `restaurant-business-metrics-etl` completed successfully in **3 minutes 22 seconds** using two G.1X workers. This timing describes one run.

## Analytical Datasets

| Athena table | Observed rows | Purpose |
|---|---:|---|
| `sales_trends` | 98,498 | Sales by period and aggregation level |
| `sales_seasonality` | 60,048 | Seasonal sales patterns |
| `location_performance` | 28 | Location comparisons |
| `discount_effectiveness` | 601 | Discount field coverage and revenue analysis |
| `customer_rfm` | 20,174 | Customer segments |
| `customer_daily_snapshot` | 10,835,964 | Customer spending history by date |
| `customer_churn` | 20,174 | Rule-based churn risk indicators |
| `loyalty_performance` | 2 | Loyalty comparisons |

**Aggregation rules.** Select one reporting level when totaling sales. Combining overlapping rollups double-counts transactions. For cumulative spending, select the snapshot date of interest. Summing daily balances counts earlier purchases repeatedly.

## Data Quality & Revenue Reconciliation

Source and dashboard order counts and revenue totals matched. Separating orders by customer ID availability explains the difference between customer spending and total sales.

| Revenue component | Amount |
|---|---:|
| Identified customer spending | $1,612,523.20 |
| Orders with missing or blank customer IDs | $166,205.94 |
| **Reconciled revenue** | **$1,778,729.14** |
| **Unexplained difference** | **$0.00** |

The source field `ITEM_AMOUNT` reproduces dashboard revenue. Adding option amounts separately would increase the total by **$85,245.14**. Confirm the pricing definition before changing this calculation. Source validation also flagged 12 pricing anomalies that still require business review.

## Customer Segmentation

Recency, frequency, and monetary value (RFM) rules assigned **20,174 unique customer keys** to five segments. Frequency and spending use a six-month window. Historical customer lifetime value (CLV) measures observed spending to date. Average historical CLV across identified customers was **$79.93**.

| Segment | Customers | Average historical CLV |
|---|---:|---:|
| Regular | 8,620 | $54.41 |
| Churn risk | 8,070 | $49.81 |
| Loyal | 1,868 | $126.85 |
| VIP | 1,165 | $425.50 |
| New | 451 | $19.60 |

The project prioritizes new customers using a 30-day threshold. VIP eligibility requires at least five orders plus qualifying scores. Loyal customers require at least two orders after higher-priority rules are applied. These thresholds are specific to this project.

## Dashboard & Interpretation

| Dashboard page | What to examine |
|---|---|
| Executive Overview | Revenue, order volume, and average order value |
| Sales Trends and Seasonality | Changes in demand over time |
| Location Performance | Differences across restaurant locations |
| Discount Effectiveness | Data availability for promotion analysis |
| Customer Lifetime Value and RFM | Historical spending and purchasing patterns |
| Customer Churn | Customers flagged for retention review |
| Loyalty Performance | Sales metrics by loyalty status |

**Interpretation limits**

- The source metadata review found no discount, promotion, or coupon fields. Discount impact remains unknown.
- Churn risk flags indicate inactivity under the project rules. They do not establish customer departure. Historical CLV does not forecast future spending.
- All seven pages loaded during validation. Individual chart values and metric definitions received only partial review.

## Repository Guide

- [Dashboard](./restaurant-business-dashboard/) — Streamlit application
- [SQL Server](./sql_server/) — database scripts
- [Source code](./src/) — pipeline implementation
- [Dependencies](./requirements.txt) — Python packages

## Run the Dashboard Locally

The dashboard queries existing AWS resources. These steps start the application and assume the data pipeline has already run.

### Prerequisites

- Python and PowerShell
- AWS credentials with least-privilege access to Athena, S3, and the Glue Data Catalog
- Deployed analytical datasets, Athena tables, and a writable S3 query-results location
- The AWS region for your deployment. The documented run used `us-east-1`.

### Start Streamlit

From the repository root in PowerShell, run the following commands.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pip install streamlit pyathena
cd restaurant-business-dashboard
python -m streamlit run app.py --server.address 127.0.0.1
```

Open [the local dashboard](http://localhost:8501). Enter your Athena workgroup and S3 query-results path. The demonstration used the `primary` workgroup.

### Security & Cost Management

Keep credentials, database passwords, `.env` files, raw customer records, private identifiers, backups, and sensitive logs out of version control. Share only sanitized examples and validation evidence.

After a demonstration, review RDS instances, snapshots, Glue schedules, S3 storage, and project-specific networking resources. Remove only resources you no longer need and check AWS billing for remaining charges.

## Author

**Melkamu Teshome**

Data Engineer | Cloud Data Platforms | Analytics Engineering

[GitHub Profile](https://github.com/melkamuteshome)
