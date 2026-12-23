# Restaurant Business Intelligence — AWS Data Engineering and Analytics Platform

![SQL Server](https://img.shields.io/badge/SQL_Server-Database-CC2927)
![RDS](https://img.shields.io/badge/Amazon_RDS-Source-527FFF)
![Glue](https://img.shields.io/badge/AWS_Glue-ETL-8C4FFF)
![PySpark](https://img.shields.io/badge/PySpark-Processing-E25A1C)
![Athena](https://img.shields.io/badge/Athena-Analytics-4053D6)
![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B)

![Orders](https://img.shields.io/badge/Orders-131%2C328-blue)
![Revenue](https://img.shields.io/badge/Revenue-%241.78M-00897B)
![Snapshots](https://img.shields.io/badge/Snapshot_Records-10.8M%2B-4053D6)
![Datasets](https://img.shields.io/badge/Analytical_Datasets-8-8C4FFF)
![Reconciliation](https://img.shields.io/badge/Revenue_Variance-%240.00-success)

## Project Overview

An end-to-end AWS data engineering pipeline that processes **131,328 restaurant orders** and **203,518 order lines**, representing **$1.78 million in revenue**, to support sales performance analysis, customer segmentation, retention analysis, and location-level reporting.

The pipeline integrates Amazon RDS for SQL Server, AWS Glue and PySpark for distributed data transformation, Amazon S3 for Parquet-based analytical storage, and Amazon Athena for serverless SQL analytics.

The transformation process generates **eight analytical datasets**, including **10.8 million customer-level daily snapshot records**, enabling historical analysis of purchasing behavior, customer engagement, and retention.

Revenue reconciliation accounts for **$166,205.94 in sales from orders without customer IDs**, preserving complete revenue reporting while restricting customer segmentation to identified customers. This approach achieved a **$0.00 unexplained revenue difference** between source and dashboard totals.

A seven-page interactive Streamlit dashboard provides insights into revenue trends, seasonal demand, customer behavior, loyalty, and restaurant location performance.

## Key Project Metrics

| Category | Metric | Result |
|---|---|---:|
| **Data Processing** | Restaurant orders processed | 131,328 |
| **Data Processing** | Order line items processed | 203,518 |
| **Data Processing** | Identified customers | 20,174 |
| **Data Engineering** | Daily customer snapshot records | 10,835,964 |
| **Data Engineering** | Analytical datasets generated | 8 |
| **Business Performance** | Total revenue | $1,778,729.14 |
| **Business Performance** | Average order value | $13.54 |
| **Data Quality** | Revenue from orders without customer IDs | $166,205.94 |
| **Data Quality** | Unexplained revenue difference | $0.00 |
| **Business Intelligence** | Interactive dashboard pages | 7 |

## Business Challenge

Restaurant operations generate transactional data across multiple locations, customers, products, and reporting periods. Transforming these records into consistent business metrics requires integrating operational data, preserving historical customer behavior, and maintaining financial reporting accuracy.

The project addresses several business and data engineering challenges:

- Consolidating transactional data into reusable analytical datasets.
- Preserving historical customer purchasing behavior through daily snapshots.
- Maintaining complete revenue reporting despite missing customer identifiers.
- Supporting consistent customer segmentation and retention analysis.
- Enabling efficient sales analysis across locations and reporting periods.
- Identifying data limitations affecting promotional effectiveness analysis.

## Business Questions

### Revenue & Sales Performance

- How do revenue, order volume, and average order value change over time?
- Which restaurant locations generate the highest revenue?
- How does seasonal demand influence sales performance?

### Customer Behavior & Retention

- Which customers generate the highest revenue and purchase most frequently?
- Which customers exhibit signs of inactivity or potential churn?
- How does purchasing behavior vary across customer segments?

### Loyalty & Promotional Performance

- How does purchasing behavior differ between loyalty and non-loyalty customers?
- Does the available data support reliable measurement of discount effectiveness?

### Data Quality & Financial Reconciliation

- How much revenue is associated with orders without customer identifiers?
- Do analytical revenue totals reconcile with source transactions?

## Data Architecture

The platform implements an end-to-end AWS batch data pipeline that transforms relational restaurant transactions into validated analytical datasets for business intelligence and customer analytics.

The architecture separates operational data storage, distributed processing, analytical storage, metadata management, and data consumption. This separation enables independent management of computing and storage resources while supporting maintainability and cost efficiency.

AWS Glue and PySpark transform source data into eight analytical datasets stored in Amazon S3 using Apache Parquet. The AWS Glue Data Catalog manages table metadata, while Amazon Athena provides serverless SQL access for analytical queries and data validation.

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

| Architecture Layer | Technology | Engineering Responsibility |
|---|---|---|
| Source Systems | Amazon RDS, SQL Server | Relational transaction and customer data storage |
| Data Extraction | AWS Glue | Batch extraction from relational source tables |
| Distributed Processing | PySpark | Data cleansing, joins, aggregation, and business rule implementation |
| Historical Processing | PySpark | Daily customer snapshots for longitudinal analysis |
| Analytical Storage | Amazon S3, Apache Parquet | Columnar storage of transformed analytical datasets |
| Metadata Management | AWS Glue Data Catalog | Centralized schema and table metadata management |
| Query Engine | Amazon Athena | Serverless SQL analytics and data validation |
| Data Quality | SQL, Python | Revenue reconciliation and business rule validation |
| Monitoring | Amazon CloudWatch | ETL execution logging and operational monitoring |
| Security | AWS IAM | Role-based access to AWS resources |
| Business Intelligence | Streamlit, Plotly | Interactive dashboards and business performance reporting |

---

## Engineering Design Decisions

| Design Consideration | Engineering Decision | Rationale |
|---|---|---|
| Processing Strategy | AWS Glue 5.0 and PySpark batch processing | Supports distributed transformations and historical reporting |
| Storage Architecture | Amazon S3 and Apache Parquet | Enables columnar storage and efficient analytical queries |
| Compute and Storage Separation | AWS Glue, Amazon S3, and Amazon Athena | Allows independent management of processing, storage, and querying resources |
| Historical Tracking | Daily customer snapshots | Preserves historical purchasing behavior for retention analysis |
| Data Integrity | Source-to-target revenue reconciliation | Maintains consistency between operational and analytical revenue totals |
| Missing Customer Identifiers | Separate revenue reporting from customer segmentation | Preserves complete revenue without distorting customer-level metrics |
| Query Architecture | Serverless SQL using Amazon Athena | Eliminates the need for a dedicated analytical database server |
| Data Governance | AWS Glue Data Catalog and IAM | Centralizes metadata management and resource access controls |
| Observability | Amazon CloudWatch | Supports execution monitoring and troubleshooting |
| Cost Optimization | Serverless processing and columnar storage | Reduces the need for continuously provisioned analytical infrastructure |

## Pipeline Execution Performance

| Execution Metric | Recorded Result |
|---|---|
| ETL Job | `restaurant-business-metrics-etl` |
| Execution Date | December 8, 2026 |
| Processing Engine | AWS Glue 5.0 / PySpark |
| Worker Type | G.1X |
| Number of Workers | 2 |
| Execution Duration | 3 minutes 22 seconds |
| Execution Status | Successful |

The recorded execution demonstrates successful completion of the ETL workload using two G.1X workers. Execution duration reflects a single observed run and may vary with data volume and resource configuration.

---

## Analytical Datasets

The AWS Glue ETL pipeline generates eight analytical datasets stored in Amazon S3 using Apache Parquet and registered in the AWS Glue Data Catalog for querying through Amazon Athena.

| Athena Table | Record Count | Analytical Focus | Business Application |
|---|---:|---|---|
| `sales_trends` | 98,498 | Time-based sales aggregation | Revenue monitoring and trend analysis |
| `sales_seasonality` | 60,048 | Seasonal purchasing patterns | Demand planning and seasonal analysis |
| `location_performance` | 28 | Location-level performance | Restaurant performance benchmarking |
| `discount_effectiveness` | 601 | Discount coverage and revenue | Promotional analysis and data completeness assessment |
| `customer_rfm` | 20,174 | Recency, Frequency, Monetary value | Customer segmentation and targeted marketing |
| `customer_daily_snapshot` | 10,835,964 | Daily customer spending history | Historical behavior and retention analysis |
| `customer_churn` | 20,174 | Rule-based inactivity indicators | Customer retention and churn risk assessment |
| `loyalty_performance` | 2 | Loyalty membership comparison | Loyalty program performance analysis |

### Data Modeling & Aggregation Rules

- **Sales Aggregation** — Sales metrics are calculated at multiple reporting levels. Queries must select a consistent aggregation level to prevent double-counting transactions.

- **Historical Snapshots** — Daily customer snapshots preserve cumulative purchasing behavior at the customer-date level. Point-in-time analysis requires selecting the appropriate snapshot date.

- **Customer Segmentation** — RFM and churn analysis use identified customers to maintain consistent customer-level metrics.

- **Revenue Completeness** — Orders without customer identifiers remain included in overall revenue reporting to preserve financial accuracy.

## Data Quality & Revenue Reconciliation

Source and dashboard order counts and revenue totals matched. Separating orders by customer ID availability explains the difference between customer spending and total sales.

| Revenue component | Amount |
|---|---:|
| Identified customer spending | $1,612,523.20 |
| Orders with missing or blank customer IDs | $166,205.94 |
| **Reconciled revenue** | **$1,778,729.14** |
| **Unexplained difference** | **$0.00** |

### Source Data Validation & Pricing Integrity

Source-level validation identified differences in revenue calculations and pricing inconsistencies requiring further business review.

| Validation Area | Finding | Engineering Decision |
|---|---|---|
| Revenue Calculation | `ITEM_AMOUNT` reproduces dashboard revenue | Retain the validated revenue calculation |
| Option Amounts | Separate inclusion increases revenue by $85,245.14 | Exclude additional option amounts pending confirmation of pricing rules |
| Pricing Anomalies | 12 anomalies identified | Flag for business review before applying corrections |

These findings highlight the importance of validating source-system pricing definitions before implementing financial aggregation rules. Unresolved pricing anomalies are documented separately from reconciled revenue totals to maintain reporting transparency.

## Customer Segmentation & Behavioral Analytics

The pipeline applies Recency, Frequency, and Monetary (RFM) analysis to segment **20,174 identified customers** into five behavioral categories, supporting customer retention, loyalty analysis, and targeted marketing.

### Segmentation Methodology

| Metric | Definition |
|---|---|
| Recency | Time elapsed since the customer's most recent purchase |
| Frequency | Number of orders within the six-month analysis window |
| Monetary Value | Total customer spending within the six-month analysis window |
| Historical Customer Lifetime Value (CLV) | Total observed customer spending to date |

### Customer Segmentation Results

| Customer Segment | Customers | Customer Share | Average Historical CLV |
|---|---:|---:|---:|
| Regular | 8,620 | 42.73% | $54.41 |
| Churn Risk | 8,070 | 40.00% | $49.81 |
| Loyal | 1,868 | 9.26% | $126.85 |
| VIP | 1,165 | 5.77% | $425.50 |
| New | 451 | 2.24% | $19.60 |
| **Total / Overall Average** | **20,174** | **100%** | **$79.93** |

### Key Business Insights

- **Customer Retention** — Approximately 40% of identified customers fall into the churn-risk segment, highlighting an opportunity for targeted re-engagement.
- **High-Value Customers** — VIP customers represent approximately 5.77% of identified customers and have an average historical CLV of $425.50.
- **Customer Loyalty** — Loyal customers demonstrate higher average historical spending than regular customers.
- **Customer Acquisition** — New customers provide an opportunity to evaluate onboarding and repeat-purchase strategies.

### Segmentation Business Rules

- New customers receive classification priority using a 30-day threshold.
- VIP classification requires at least five orders and qualifying RFM scores.
- Loyal classification requires at least two orders after higher-priority rules are applied.
- Churn risk is determined using rule-based behavioral indicators.

Classification thresholds are specific to this project. Historical CLV represents observed customer spending, while churn-risk classification indicates potential inactivity rather than a confirmed future outcome.

---

## Business Intelligence Dashboard

A seven-page interactive Streamlit dashboard connects to Amazon Athena through PyAthena, enabling users to explore restaurant performance, customer behavior, revenue trends, and operational metrics.

### Dashboard Capabilities

| Dashboard Module | Analytical Focus | Business Application |
|---|---|---|
| Executive Overview | Revenue, order volume, and average order value | Executive performance monitoring |
| Sales Trends & Seasonality | Historical sales and seasonal demand patterns | Demand planning and trend analysis |
| Location Performance | Comparative restaurant performance | Location benchmarking |
| Discount Effectiveness | Promotional data availability and completeness | Assessment of promotional analysis feasibility |
| Customer Lifetime Value & RFM | Historical spending and purchasing behavior | Customer segmentation and marketing strategy |
| Customer Churn | Rule-based inactivity indicators | Customer retention planning |
| Loyalty Performance | Revenue and purchasing behavior by loyalty status | Loyalty program assessment |

### Validation & Analytical Limitations

| Area | Validation Finding | Analytical Implication |
|---|---|---|
| Promotional Data | Source metadata contains no identified discount, promotion, or coupon fields | Discount effectiveness cannot be established from the available data |
| Churn Classification | Customer inactivity is evaluated using predefined business rules | Churn indicators support retention analysis without confirming customer departure |
| Customer Lifetime Value | Historical CLV represents observed spending | Future customer spending is outside the scope of this calculation |
| Dashboard Validation | All seven dashboard pages loaded successfully | Individual chart values and metric definitions were partially reviewed |

---

## Repository Structure

| Directory / File | Description |
|---|---|
| [restaurant-business-dashboard](./restaurant-business-dashboard/) | Streamlit application and interactive dashboard components |
| [sql_server](./sql_server/) | SQL Server database scripts |
| [src](./src/) | Data pipeline implementation and transformation logic |
| [requirements.txt](./requirements.txt) | Python package dependencies |
| [README.md](./README.md) | Project documentation and implementation guide |

---

## Installation & Local Execution

The dashboard queries analytical datasets hosted on AWS. The following instructions assume that the data pipeline has already executed successfully and the required cloud resources are available.

### Prerequisites

- Python
- PowerShell
- AWS credentials with appropriate IAM permissions
- Amazon Athena workgroup
- Amazon S3 analytical datasets and writable query-results location
- AWS Glue Data Catalog tables
- Configured AWS region (the documented deployment uses `us-east-1`)

### 1. Create a Virtual Environment

Run the following commands from the repository root.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 2. Install Dependencies

```powershell
python -m pip install -r requirements.txt
python -m pip install streamlit pyathena
```

### 3. Launch the Dashboard

```powershell
Set-Location restaurant-business-dashboard
python -m streamlit run app.py --server.address 127.0.0.1
```

### 4. Configure the Application

Open [http://localhost:8501](http://localhost:8501) and provide the required Athena workgroup and S3 query-results location.

The documented deployment uses the following configuration.

| Configuration | Value |
|---|---|
| AWS Region | `us-east-1` |
| Athena Workgroup | `primary` |
| Athena Database | `restaurant_analytics_v2_db` |
| Source Database | `restaurant_db` |
| Storage Format | Apache Parquet |

---

## Security & Cost Management

### Security Practices

- Apply least-privilege IAM permissions for AWS resource access.
- Keep AWS credentials and database passwords outside source control.
- Exclude `.env` files, raw customer records, private identifiers, backups, and sensitive execution logs from Git repositories.
- Publish only sanitized datasets, configuration examples, and validation evidence.

### Cost Management

- Use Apache Parquet to reduce unnecessary data scanning.
- Use Amazon Athena for serverless analytical queries.
- Review AWS Glue job schedules and resource configurations.
- Monitor RDS instances, snapshots, S3 storage, and networking resources.
- Remove unused resources after demonstrations and review AWS billing for remaining charges.

---

## Author

**Melkamu Teshome**

Data Engineer | Cloud Data Platforms | Analytics Engineering

[GitHub Profile](https://github.com/melkamuteshome)