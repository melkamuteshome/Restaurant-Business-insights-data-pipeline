
import os
import pandas as pd
import streamlit as st
import plotly.express as px
from pyathena import connect

# ==========================================
# 1. DASHBOARD CONFIGURATION
# ==========================================

st.set_page_config(
    page_title="Restaurant Business Insights",
    page_icon="🍽️",
    layout="wide"
)

REGION = "us-east-1"
DATABASE = "restaurant_analytics_v2_db"

st.title("🍽️ Restaurant Business Insights")
st.caption("AWS Glue | Amazon S3 | Athena | Streamlit")

# ==========================================
# 2. ATHENA CONNECTION
# ==========================================

with st.sidebar:
    st.header("AWS Configuration")

    workgroup = st.text_input(
        "Athena workgroup",
        value="primary"
    )

    output_location = st.text_input(
        "Athena query results S3 path",
        value=os.getenv("ATHENA_OUTPUT", "")
    )

    if st.button("Refresh dashboard"):
        st.cache_data.clear()

@st.cache_data(ttl=900, show_spinner="Querying Athena...")
def query(sql, workgroup, output_location):
    settings = {
        "region_name": REGION,
        "schema_name": DATABASE,
        "work_group": workgroup
    }

    if output_location:
        settings["s3_staging_dir"] = output_location

    conn = connect(**settings)

    try:
        cursor = conn.cursor()
        cursor.execute(sql)

        columns = [c[0] for c in cursor.description]
        return pd.DataFrame(
            cursor.fetchall(),
            columns=columns
        )
    finally:
        conn.close()


def run(sql):
    return query(sql, workgroup, output_location)


def table(name):
    return f'"{DATABASE}"."{name}"'


def quote(name):
    return '"' + name.replace('"', '""') + '"'


# ==========================================
# 3. DATASET CONFIGURATION
# ==========================================

PAGES = {
    "Executive Overview": None,
    "Sales Trends and Seasonality": [
        "sales_trends",
        "sales_seasonality"
    ],
    "Location Performance": [
        "location_performance"
    ],
    "Discount Effectiveness": [
        "discount_effectiveness"
    ],
    "Customer Lifetime Value and RFM": [
        "customer_rfm",
        "customer_daily_snapshot"
    ],
    "Customer Churn": [
        "customer_churn"
    ],
    "Loyalty Performance": [
        "loyalty_performance"
    ]
}

page = st.sidebar.radio(
    "Dashboard navigation",
    list(PAGES.keys())
)

# ==========================================
# 4. EXECUTIVE OVERVIEW
# ==========================================

def overview():

    sales = run(f"""
        SELECT
            currency_code,
            SUM(net_revenue) AS revenue
        FROM {table('discount_effectiveness')}
        GROUP BY currency_code
    """)

    orders = run(f"""
        SELECT
            currency_code,
            SUM(total_orders) AS orders,
            SUM(total_discounts) AS discounts
        FROM {table('discount_effectiveness')}
        GROUP BY currency_code
    """)

    customers = run(f"""
        SELECT
            currency_code,
            COUNT(DISTINCT customer_key) AS customers,
            SUM(historical_clv) AS total_clv,
            AVG(historical_clv) AS avg_clv
        FROM {table('customer_churn')}
        GROUP BY currency_code
    """)

    data = sales.merge(
        orders, on="currency_code", how="outer"
    ).merge(
        customers, on="currency_code", how="outer"
    )

    currency = st.selectbox(
        "Currency",
        data["currency_code"].dropna().unique()
    )

    row = data[data["currency_code"] == currency].iloc[0]

    a, b, c = st.columns(3)

    a.metric(
        "Total Net Revenue",
        f"{currency} {float(row['revenue']):,.2f}"
    )

    b.metric(
        "Total Orders",
        f"{int(row['orders']):,}"
    )

    c.metric(
        "Total Customers",
        f"{int(row['customers']):,}"
    )

    d, e, f = st.columns(3)

    d.metric(
        "Average Historical CLV",
        f"{currency} {float(row['avg_clv']):,.2f}"
    )

    e.metric(
        "Total Historical CLV",
        f"{currency} {float(row['total_clv']):,.2f}"
    )

    aov = (
        float(row["revenue"]) / float(row["orders"])
        if row["orders"] else 0
    )

    f.metric(
        "Average Order Value",
        f"{currency} {aov:,.2f}"
    )

    st.subheader("Business Performance Summary")

    st.dataframe(data, use_container_width=True)

    st.subheader("Discount Data Coverage")

    if float(row["discounts"]) == 0:
        st.warning(
            "No discounts are recorded in the analytical "
            "dataset. Discount effectiveness cannot be "
            "reliably estimated without discount data."
        )

    st.info(
        "Historical CLV measures observed customer spending, "
        "not predicted future customer lifetime value."
    )


# ==========================================
# 5. INTERACTIVE ANALYTICAL DASHBOARDS
# ==========================================

def explore_dataset(name):

    st.subheader(name.replace("_", " ").title())

    schema = run(f"""
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = '{DATABASE}'
          AND table_name = '{name}'
        ORDER BY ordinal_position
    """)

    columns = schema["column_name"].tolist()

    numeric_types = (
        "integer", "bigint", "smallint",
        "tinyint", "decimal", "double", "real"
    )

    numeric = [
        r.column_name
        for r in schema.itertuples()
        if r.data_type.startswith(numeric_types)
    ]

    dimensions = [
        c for c in columns if c not in numeric
    ]

    if not dimensions:
        dimensions = columns

    count = run(f"""
        SELECT COUNT(*) AS total_rows
        FROM {table(name)}
    """)

    st.metric(
        "Dataset Records",
        f"{int(count.iloc[0, 0]):,}"
    )

    if "currency_code" in columns:

        currencies = run(f"""
            SELECT DISTINCT currency_code
            FROM {table(name)}
            WHERE currency_code IS NOT NULL
            ORDER BY currency_code
        """)

        currency = st.selectbox(
            "Currency",
            currencies["currency_code"].tolist(),
            key=f"{name}_currency"
        )

        safe_currency = str(currency).replace("'", "''")

        condition = (
            f"WHERE currency_code = '{safe_currency}'"
        )
    else:
        condition = ""

    if name == "sales_trends":
        for field in ("period_type", "aggregation_level"):
            choices = run(f"SELECT DISTINCT {quote(field)} AS choice FROM {table(name)} {condition} ORDER BY 1")
            options = choices["choice"].dropna().tolist()
            if not options:
                st.warning(f"No available values for {field}")
                return
            preferred_value = next((v for v in options if str(v).lower() in ("daily", "day", "detail", "restaurant_category")), options[0])
            selected = st.selectbox(field, options, index=options.index(preferred_value), key=f"{name}_{field}")
            safe = str(selected).replace("'", "''")
            condition += (" AND " if condition else "WHERE ") + f"{quote(field)} = '{safe}'"
        st.caption("One period type and aggregation level are selected to avoid combining overlapping rollups.")

    numeric = [c for c in numeric if c not in ("customer_key", "revenue_rank", "clv_quintile", "latest_loyalty", "r_score", "f_score", "m_score")]
    if numeric:

        left, middle, right = st.columns(3)

        default_dimensions = {"sales_trends": "period_date", "sales_seasonality": "season", "location_performance": "restaurant_id", "discount_effectiveness": "discount_status", "customer_rfm": "customer_segment", "customer_daily_snapshot": "snapshot_date", "customer_churn": "churn_risk", "loyalty_performance": "is_loyalty"}
        default_dimension = default_dimensions.get(name)
        dimension = left.selectbox(
            "Group by",
            dimensions,
            index=dimensions.index(default_dimension) if default_dimension in dimensions else 0,
            key=f"{name}_dimension"
        )

        preferred = next(
            (
                c for c in [
                    "net_revenue",
                    "total_sales",
                    "total_revenue",
                    "historical_clv",
                    "total_orders",
                    "daily_spend"
                ]
                if c in numeric
            ),
            numeric[0]
        )

        metric = middle.selectbox(
            "Business metric",
            numeric,
            index=numeric.index(preferred),
            key=f"{name}_metric"
        )

        nonadditive = metric.startswith("average_") or metric in ("recency_days", "retention_rate", "repeat_purchase_rate", "discount_rate_pct", "spend_change_pct", "orders_per_day", "orders_per_week", "active_sales_days", "calendar_days")
        cumulative = name == "customer_daily_snapshot" and metric in ("historical_clv", "lifetime_orders") and dimension != "snapshot_date"
        aggregations = ["AVG", "COUNT", "MIN", "MAX"] if nonadditive or cumulative else ["SUM", "AVG", "COUNT", "MIN", "MAX"]
        aggregation = right.selectbox(
            "Aggregation",
            aggregations,
            index=aggregations.index("AVG") if metric == "historical_clv" else 0,
            key=f"{name}_{metric}_{dimension}_aggregation"
        )

        chart_type = st.selectbox(
            "Chart type",
            ["Bar", "Line", "Pie"],
            key=f"{name}_chart"
        )

        order = (
            "category"
            if chart_type == "Line"
            else "metric_value DESC"
        )

        result = run(f"""
            SELECT
                {quote(dimension)} AS category,
                {aggregation}({quote(metric)}) AS metric_value
            FROM {table(name)}
            {condition}
            GROUP BY {quote(dimension)}
            ORDER BY {order}
            LIMIT 2000
        """)

        result["metric_value"] = pd.to_numeric(
            result["metric_value"],
            errors="coerce"
        )

        if chart_type == "Line":

            fig = px.line(
                result,
                x="category",
                y="metric_value",
                markers=True
            )

        elif chart_type == "Pie" and result["metric_value"].ge(0).all() and result["metric_value"].sum() > 0:

            fig = px.pie(
                result,
                names="category",
                values="metric_value",
                hole=0.4
            )

        else:

            if chart_type == "Pie":
                st.info("Pie charts require nonnegative values and a positive total; showing a bar chart instead.")
            fig = px.bar(
                result,
                x="category",
                y="metric_value",
                color="metric_value"
            )

        fig.update_layout(
            title=f"{aggregation} of {metric} by {dimension}",
            xaxis_title=dimension,
            yaxis_title=metric
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
            key=f"{name}_plot"
        )

        st.caption(
            "Charts display up to 2,000 groups. "
            "Select aggregations appropriate to the metric."
        )

        st.download_button(
            "Download aggregated results",
            result.to_csv(index=False),
            file_name=f"{name}_summary.csv",
            mime="text/csv",
            key=f"{name}_download"
        )

    # --------------------------------------
    # Dataset preview
    # --------------------------------------

    with st.expander("Preview dataset"):

        preview = run(f"""
            SELECT *
            FROM {table(name)}
            {condition}
            LIMIT 100
        """)

        st.dataframe(
            preview,
            use_container_width=True
        )

    with st.expander("Dataset schema"):
        st.dataframe(
            schema,
            use_container_width=True
        )

    if name == "discount_effectiveness":
        st.warning(
            "The source database has no identified discount, "
            "promotion or coupon columns. Treat discount "
            "effectiveness as unavailable, not zero impact."
        )

    if name == "customer_churn":
        st.info(
            "Churn risk is an analytical classification, "
            "not a confirmed customer departure."
        )

    if name == "customer_daily_snapshot":
        st.info(
            "Historical CLV and lifetime order counts are "
            "cumulative metrics. Do not sum them across "
            "multiple snapshot dates."
        )


# ==========================================
# 6. RUN APPLICATION
# ==========================================

try:

    if page == "Executive Overview":

        overview()

    else:

        st.header(page)

        for dataset in PAGES[page]:
            explore_dataset(dataset)
            st.divider()

except Exception as error:

    st.error(f"Dashboard error: {error}")

    st.info(
        "Check the error above for SQL/schema issues, AWS credentials, Athena workgroup, S3 query results location or IAM permissions."
    )

st.divider()

st.caption(
    "Restaurant Business Insights | "
    "End-to-End Data Engineering Project"
)
