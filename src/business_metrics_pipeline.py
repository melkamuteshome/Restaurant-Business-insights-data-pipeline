import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# =====================================================
# 1. CONFIGURATION
# =====================================================

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

OUTPUT = ROOT / "data" / "analytics"
OUTPUT.mkdir(parents=True, exist_ok=True)

RFM_MONTHS = 6
CHURN_DAYS = 45
SPEND_DECLINE = -30

spark = (
    SparkSession.builder
    .appName("RestaurantBusinessMetrics")
    .master("local[4]")
    .config(
        "spark.driver.extraClassPath",
        str(ROOT / "drivers/mssql-jdbc-12.8.1.jre11.jar")
    )
    .config(
        "spark.executor.extraClassPath",
        str(ROOT / "drivers/mssql-jdbc-12.8.1.jre11.jar")
    )
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

jdbc_url = (
    f"jdbc:sqlserver://{os.environ['DB_SERVER']}:"
    f"{os.environ['DB_PORT']};"
    f"databaseName={os.environ['DB_NAME']};"
    "encrypt=true;"
    "trustServerCertificate=false;"
    "loginTimeout=30;"
)

properties = {
    "user": os.environ["DB_USER"],
    "password": os.environ["DB_PASSWORD"],
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}


def read_table(name):
    return spark.read.jdbc(
        url=jdbc_url,
        table=f"warehouse.{name}",
        properties=properties
    )


def save(df, name):
    import os
    from pathlib import Path

    if os.name == "nt":
        import pyarrow as pa
        import pyarrow.parquet as pq

        folder = Path(OUTPUT) / name
        folder.mkdir(parents=True, exist_ok=True)

        temp = folder / "output.tmp"
        target = folder / "part-00000.parquet"

        schema = pa.Schema.from_pandas(
            df.limit(0).toPandas(),
            preserve_index=False
        )

        from pyspark.sql.pandas.types import to_arrow_schema
        schema = to_arrow_schema(df.schema)

        with pq.ParquetWriter(temp, schema) as writer:
            batch = []

            for row in df.toLocalIterator():
                batch.append(row.asDict(recursive=True))

                if len(batch) >= 50000:
                    writer.write_table(
                        pa.Table.from_pylist(batch, schema=schema)
                    )
                    batch.clear()

            if batch:
                writer.write_table(
                    pa.Table.from_pylist(batch, schema=schema)
                )

        temp.replace(target)

    else:
        df.write.mode("overwrite").parquet(
            f"{OUTPUT}/{name}"
        )

    print(f"SAVED: {name}", flush=True)
def divide(a, b):
    return F.when(b != 0, a / b)


# =====================================================
# 2. EXTRACT SQL SERVER DATA
# =====================================================

try:
    print("STARTING RESTAURANT BUSINESS METRICS")

    fact = read_table("fact_order_item")

    options = read_table("fact_order_item_option")

    customers = read_table("dim_customer").select(
        "customer_key", "is_unknown"
    )

    dates = read_table("dim_date").select(
        "date_key", "full_date"
    )

    menu = read_table("dim_menu_item").select(
        "menu_item_key", "item_category", "item_name"
    )

    restaurants = read_table("dim_restaurant").select(
        "restaurant_key", "restaurant_id"
    )

    currencies = read_table("dim_currency").select(
        "currency_key", "currency_code"
    )

    # Recover holiday information from original CSV.

    holiday_source = (
        spark.read
        .option("header", True)
        .csv(str(ROOT / "data/date_dim.csv"))
    )

    holidays = (
        holiday_source
        .withColumn(
            "full_date",
            F.to_date(F.trim(F.col("date_key")), "dd-MM-yyyy")
        )
        .select(
            "full_date",
            F.lower(
                F.trim("is_holiday")
            ).isin("true", "1", "yes").alias("is_holiday"),
            "holiday_name"
        )
        .filter(F.col("full_date").isNotNull())
        .dropDuplicates(["full_date"])
    )

    calendar = dates.join(
        holidays, "full_date", "left"
    )

    # Aggregate options before joining to avoid
    # multiplying order-item revenue.

    option_metrics = (
        options.groupBy("order_item_key")
        .agg(
            F.sum("option_amount").alias("option_revenue"),
            F.sum(
                F.when(
                    F.col("option_price") < 0,
                    -F.col("option_amount")
                ).otherwise(0)
            ).alias("discount_amount"),
            F.max(
                F.when(
                    F.col("option_price") < 0, 1
                ).otherwise(0)
            ).alias("has_discount")
        )
    )

    sales = (
        fact
        .join(customers, "customer_key", "left")
        .join(calendar, "date_key", "left")
        .join(menu, "menu_item_key", "left")
        .join(restaurants, "restaurant_key", "left")
        .join(currencies, "currency_key", "left")
        .join(option_metrics, "order_item_key", "left")
        .fillna(
            0,
            subset=[
                "option_revenue",
                "discount_amount",
                "has_discount"
            ]
        )
        .withColumn(
            "net_revenue",
            F.col("base_item_amount") +
            F.col("option_revenue")
        )
        .withColumn(
            "gross_revenue",
            F.col("net_revenue") +
            F.col("discount_amount")
        )
        .withColumn(
            "season",
            F.when(
                F.month("full_date").isin(12, 1, 2),
                "Winter"
            ).when(
                F.month("full_date").isin(3, 4, 5),
                "Spring"
            ).when(
                F.month("full_date").isin(6, 7, 8),
                "Summer"
            ).otherwise("Autumn")
        )
        .withColumn(
            "week_start",
            F.date_trunc("week", "full_date").cast("date")
        )
        .withColumn(
            "month_start",
            F.trunc("full_date", "month")
        )
        .cache()
    )

    source_count = fact.count()

    assert sales.count() == source_count, (
        "Join changed the order-item record count."
    )

    assert sales.filter(
        F.col("full_date").isNull()
    ).count() == 0, "Missing transaction dates."

    as_of = sales.agg(
        F.max("full_date")
    ).first()[0]

    reference = F.lit(as_of).cast("date")

    print("Order lines:", source_count)
    print("Analysis date:", as_of)

    known = sales.filter(
        F.col("is_unknown") == False
    )

    customer_keys = [
        "customer_key",
        "currency_code"
    ]

    order_keys = [
        "currency_code",
        "restaurant_key",
        "order_id"
    ]

    orders = (
        known.groupBy(
            *order_keys,
            "customer_key"
        )
        .agg(
            F.min("full_date").alias("order_date"),
            F.min("creation_time_utc").alias("order_time"),
            F.sum("net_revenue").alias("order_revenue"),
            F.max(
                F.col("is_loyalty").cast("int")
            ).alias("loyalty")
        )
        .cache()
    )

    # =================================================
    # 3. DAILY CUSTOMER LIFETIME VALUE
    # =================================================

    daily = (
        orders.groupBy(
            *customer_keys, "order_date"
        )
        .agg(
            F.sum("order_revenue").alias("daily_spend"),
            F.count("*").alias("daily_orders")
        )
        .withColumnRenamed(
            "order_date", "snapshot_date"
        )
    )

    customer_calendar = (
        orders.groupBy(*customer_keys)
        .agg(
            F.min("order_date").alias("first_order_date")
        )
        .withColumn(
            "snapshot_date",
            F.explode(
                F.sequence(
                    "first_order_date", reference
                )
            )
        )
    )

    cumulative = (
        Window.partitionBy(*customer_keys)
        .orderBy("snapshot_date")
        .rowsBetween(
            Window.unboundedPreceding,
            Window.currentRow
        )
    )

    clv_rank = (
        Window.partitionBy(
            "snapshot_date", "currency_code"
        )
        .orderBy(
            F.col("historical_clv").desc(),
            "customer_key"
        )
    )

    snapshots = (
        customer_calendar
        .join(
            daily,
            customer_keys + ["snapshot_date"],
            "left"
        )
        .fillna(
            0,
            subset=["daily_spend", "daily_orders"]
        )
        .withColumn(
            "historical_clv",
            F.sum("daily_spend").over(cumulative)
        )
        .withColumn(
            "lifetime_orders",
            F.sum("daily_orders").over(cumulative)
        )
        .withColumn(
            "last_order_date",
            F.max(
                F.when(
                    F.col("daily_orders") > 0,
                    F.col("snapshot_date")
                )
            ).over(cumulative)
        )
        .withColumn(
            "recency_days",
            F.datediff(
                "snapshot_date", "last_order_date"
            )
        )
        .withColumn(
            "clv_quintile",
            F.ntile(5).over(clv_rank)
        )
        .withColumn(
            "clv_segment",
            F.when(
                F.col("clv_quintile") == 1, "High"
            ).when(
                F.col("clv_quintile") == 5, "Low"
            ).otherwise("Medium")
        )
    )

    save(snapshots, "customer_daily_snapshot")

    # Reuse the persisted result.

    latest = (
    snapshots
    .filter(
        F.col("snapshot_date") == reference
    )
    .cache()
    )

    # =================================================
    # 4. RFM SEGMENTATION
    # =================================================

    recent = orders.filter(
        F.col("order_date") >=
        F.add_months(reference, -RFM_MONTHS)
    )

    recent_metrics = (
        recent.groupBy(*customer_keys)
        .agg(
            F.count("*").alias("frequency"),
            F.sum("order_revenue").alias("monetary")
        )
    )

    rw = Window.partitionBy(
        "currency_code"
    ).orderBy(
        F.col("recency_days").desc(),
        "customer_key"
    )

    fw = Window.partitionBy(
        "currency_code"
    ).orderBy("frequency", "customer_key")

    mw = Window.partitionBy(
        "currency_code"
    ).orderBy("monetary", "customer_key")

    loyalty_window = (
        Window.partitionBy(*customer_keys)
        .orderBy(
            F.col("order_time").desc(),
            F.col("restaurant_key").desc(),
            F.col("order_id").desc()
        )
    )

    latest_loyalty = (
        orders
        .withColumn(
            "rn", F.row_number().over(loyalty_window)
        )
        .filter(F.col("rn") == 1)
        .select(
            *customer_keys,
            F.col("loyalty").alias("latest_loyalty")
        )
    )

    rfm = (
        latest
        .join(recent_metrics, customer_keys, "left")
        .join(latest_loyalty, customer_keys, "left")
        .fillna(
            0, subset=["frequency", "monetary"]
        )
        .withColumn("r_score", F.ntile(5).over(rw))
        .withColumn("f_score", F.ntile(5).over(fw))
        .withColumn("m_score", F.ntile(5).over(mw))
        .withColumn(
            "f_score",
            F.when(
                F.col("frequency") == 0, 1
            ).otherwise(F.col("f_score"))
        )
        .withColumn(
            "m_score",
            F.when(
                F.col("frequency") == 0, 1
            ).otherwise(F.col("m_score"))
        )
        .withColumn(
            "rfm_score",
            F.concat(
                "r_score", "f_score", "m_score"
            )
        )
        .withColumn(
            "customer_segment",
            F.when(
                (F.col("r_score") >= 4) &
                (F.col("f_score") >= 4) &
                (F.col("m_score") >= 4),
                "VIP"
            ).when(
                (F.col("r_score") >= 4) &
                (F.col("f_score") <= 2),
                "New Customers"
            ).when(
                (F.col("r_score") <= 2) &
                (F.col("f_score") <= 2),
                "Churn Risk"
            ).when(
                F.col("f_score") >= 4,
                "Loyal Customers"
            ).otherwise("Regular Customers")
        )
    )

    save(rfm, "customer_rfm")

    # =================================================
    # 5. CHURN INDICATORS
    # =================================================

    order_window = (
        Window.partitionBy(*customer_keys)
        .orderBy(
            "order_time",
            "restaurant_key",
            "order_id"
        )
    )

    intervals = (
        orders
        .withColumn(
            "previous_order",
            F.lag("order_time").over(order_window)
        )
        .withColumn(
            "gap_days",
            (
                F.col("order_time").cast("long") -
                F.col("previous_order").cast("long")
            ) / 86400
        )
    )

    churn_metrics = (
        intervals.groupBy(*customer_keys)
        .agg(
            F.avg("gap_days").alias("average_order_gap"),
            F.sum(
                F.when(
                    F.col("order_date") >=
                    F.date_sub(reference, 29),
                    F.col("order_revenue")
                ).otherwise(0)
            ).alias("recent_30d_spend"),
            F.sum(
                F.when(
                    (
                        F.col("order_date") >=
                        F.date_sub(reference, 59)
                    ) &
                    (
                        F.col("order_date") <
                        F.date_sub(reference, 29)
                    ),
                    F.col("order_revenue")
                ).otherwise(0)
            ).alias("previous_30d_spend")
        )
    )

    churn = (
        latest
        .join(churn_metrics, customer_keys, "left")
        .withColumn(
            "spend_change_pct",
            divide(
                F.col("recent_30d_spend") -
                F.col("previous_30d_spend"),
                F.col("previous_30d_spend")
            ) * 100
        )
        .withColumn(
            "inactivity_flag",
            F.col("recency_days") > CHURN_DAYS
        )
        .withColumn(
            "gap_flag",
            F.coalesce(
                (F.col("average_order_gap") > 0) &
                (
                    F.col("recency_days") >
                    2 * F.col("average_order_gap")
                ),
                F.lit(False)
            )
        )
        .withColumn(
            "decline_flag",
            F.coalesce(
                F.col("spend_change_pct") <= SPEND_DECLINE,
                F.lit(False)
            )
        )
        .withColumn(
            "churn_risk",
            F.when(
                F.col("inactivity_flag") &
                (
                    F.col("gap_flag") |
                    F.col("decline_flag")
                ),
                "High"
            ).when(
                F.col("inactivity_flag") |
                F.col("gap_flag") |
                F.col("decline_flag"),
                "At Risk"
            ).otherwise("Low")
        )
    )

    save(churn, "customer_churn")

    # =================================================
    # 6. SALES TRENDS AND SEASONALITY
    # =================================================

    def aggregate_sales(period, label, category=True):

        dimensions = [
            period,
            "currency_code",
            "restaurant_id"
        ]

        if category:
            dimensions.append("item_category")

        result = (
            sales.groupBy(*dimensions)
            .agg(
                F.sum("net_revenue").alias("total_sales"),
                F.countDistinct(
                    *order_keys
                ).alias("total_orders"),
                F.sum("item_quantity").alias("items_sold"),
                F.sum(
                    F.when(
                        F.col("is_holiday") == True,
                        F.col("net_revenue")
                    ).otherwise(0)
                ).alias("holiday_revenue")
            )
            .withColumnRenamed(period, "period_date")
            .withColumn("period_type", F.lit(label))
            .withColumn(
                "aggregation_level",
                F.lit(
                    "Category" if category else "Location"
                )
            )
        )

        if not category:
            result = result.withColumn(
                "item_category",
                F.lit("ALL")
            )

        return result

    trends = None

    for period, label in [
        ("full_date", "Daily"),
        ("week_start", "Weekly"),
        ("month_start", "Monthly")
    ]:
        for category in [True, False]:

            result = aggregate_sales(
                period, label, category
            )

            trends = (
                result if trends is None
                else trends.unionByName(result)
            )

    save(trends, "sales_trends")

    seasonality = (
        sales.groupBy(
            "full_date",
            "currency_code",
            "restaurant_id",
            "item_category",
            "season",
            "is_holiday",
            "holiday_name"
        )
        .agg(
            F.sum("net_revenue").alias("total_sales"),
            F.countDistinct(
                *order_keys
            ).alias("total_orders")
        )
    )

    save(seasonality, "sales_seasonality")

    # =================================================
    # 7. LOYALTY PROGRAM IMPACT
    # =================================================

    loyalty_customer = (
        known.groupBy(
            *customer_keys,
            "is_loyalty"
        )
        .agg(
            F.sum("net_revenue").alias("customer_spend"),
            F.countDistinct(
                *order_keys
            ).alias("customer_orders")
        )
        .join(
            latest.select(
                *customer_keys, "historical_clv"
            ),
            customer_keys,
            "left"
        )
    )

    loyalty = (
        loyalty_customer.groupBy(
            "currency_code", "is_loyalty"
        )
        .agg(
            F.count("*").alias("total_customers"),
            F.sum("customer_spend").alias("total_revenue"),
            F.avg("customer_spend").alias("average_spend"),
            F.avg("historical_clv").alias("average_clv"),
            F.sum("customer_orders").alias("total_orders"),
            F.sum(
                F.when(
                    F.col("customer_orders") >= 2, 1
                ).otherwise(0)
            ).alias("repeat_customers")
        )
        .withColumn(
            "repeat_purchase_rate",
            divide(
                F.col("repeat_customers"),
                F.col("total_customers")
            ) * 100
        )
        .withColumn(
            "average_order_value",
            divide(
                F.col("total_revenue"),
                F.col("total_orders")
            )
        )
    )

    save(loyalty, "loyalty_performance")

    # =================================================
    # 8. LOCATION PERFORMANCE
    # =================================================

    location_keys = [
        "restaurant_id",
        "currency_code"
    ]

    location = (
        sales.groupBy(*location_keys)
        .agg(
            F.sum("net_revenue").alias("total_revenue"),
            F.countDistinct(
                *order_keys
            ).alias("total_orders"),
            F.sum("item_quantity").alias("items_sold"),
            F.min("full_date").alias("first_sales_date"),
            F.max("full_date").alias("last_sales_date"),
            F.countDistinct(
                "full_date"
            ).alias("active_sales_days")
        )
        .withColumn(
            "calendar_days",
            F.datediff(
                "last_sales_date", "first_sales_date"
            ) + 1
        )
        .withColumn(
            "average_order_value",
            divide(
                F.col("total_revenue"),
                F.col("total_orders")
            )
        )
        .withColumn(
            "average_order_size",
            divide(
                F.col("items_sold"),
                F.col("total_orders")
            )
        )
        .withColumn(
            "orders_per_day",
            divide(
                F.col("total_orders"),
                F.col("calendar_days")
            )
        )
        .withColumn(
            "orders_per_week",
            F.col("orders_per_day") * 7
        )
    )

    retention = (
        known.groupBy(
            *location_keys, "customer_key"
        )
        .agg(
            F.countDistinct(
                *order_keys
            ).alias("customer_orders")
        )
        .groupBy(*location_keys)
        .agg(
            F.count("*").alias("known_customers"),
            F.sum(
                F.when(
                    F.col("customer_orders") >= 2, 1
                ).otherwise(0)
            ).alias("returning_customers")
        )
        .withColumn(
            "retention_rate",
            divide(
                F.col("returning_customers"),
                F.col("known_customers")
            ) * 100
        )
    )

    location = (
        location
        .join(retention, location_keys, "left")
        .withColumn(
            "revenue_rank",
            F.dense_rank().over(
                Window.partitionBy("currency_code")
                .orderBy(F.col("total_revenue").desc())
            )
        )
    )

    save(location, "location_performance")

    # =================================================
    # 9. PRICING AND DISCOUNT EFFECTIVENESS
    # =================================================

    pricing_orders = (
        sales.groupBy(
            *order_keys, "restaurant_id"
        )
        .agg(
            F.min("full_date").alias("order_date"),
            F.sum("gross_revenue").alias("gross_revenue"),
            F.sum("net_revenue").alias("net_revenue"),
            F.sum("discount_amount").alias("discount_amount"),
            F.max("has_discount").alias("has_discount"),
            F.sum("item_quantity").alias("items_sold")
        )
        .withColumn(
            "discount_status",
            F.when(
                F.col("has_discount") == 1,
                "Discounted"
            ).otherwise("Non-Discounted")
        )
        .withColumn(
            "month_start",
            F.trunc("order_date", "month")
        )
    )

    pricing = (
        pricing_orders.groupBy(
            "month_start",
            "restaurant_id",
            "currency_code",
            "discount_status"
        )
        .agg(
            F.count("*").alias("total_orders"),
            F.sum("items_sold").alias("items_sold"),
            F.sum("gross_revenue").alias("gross_revenue"),
            F.sum("net_revenue").alias("net_revenue"),
            F.sum("discount_amount").alias("total_discounts")
        )
        .withColumn(
            "average_order_value",
            divide(
                F.col("net_revenue"),
                F.col("total_orders")
            )
        )
        .withColumn(
            "discount_rate_pct",
            divide(
                F.col("total_discounts"),
                F.col("gross_revenue")
            ) * 100
        )
    )

    save(pricing, "discount_effectiveness")

    # =================================================
    # 10. CONSOLIDATED DATA QUALITY VALIDATION
    # =================================================

    print("\nFINAL REVENUE RECONCILIATION")

    reconciliation = (
        sales.groupBy("currency_code")
        .agg(
            F.count("*").alias("order_lines"),
            F.countDistinct(
                *order_keys
            ).alias("total_orders"),
            F.sum("base_item_amount").alias("base_revenue"),
            F.sum("option_revenue").alias("option_revenue"),
            F.sum("net_revenue").alias("net_revenue"),
            F.sum("discount_amount").alias("discounts"),
            F.sum("gross_revenue").alias("gross_revenue")
        )
    )

    reconciliation.show(truncate=False)

    warehouse_totals = (
        fact.agg(
            F.sum("base_item_amount").alias("base"),
            F.sum("total_option_amount").alias("options")
        ).first()
    )

    calculated = sales.agg(
        F.sum("net_revenue")
    ).first()[0]

    expected = (
        warehouse_totals["base"] +
        warehouse_totals["options"]
    )

    assert abs(calculated - expected) < 0.01, (
        "Revenue reconciliation failed."
    )

    missing_holidays = sales.filter(
        F.col("is_holiday").isNull()
    ).count()

    missing_covered_holidays = sales.filter(
        F.col("full_date").between(
            "2023-01-01", "2023-12-31"
        ) & F.col("is_holiday").isNull()
    ).count()

    assert missing_covered_holidays == 0, (
        "Holiday calendar matching failed within 2023."
    )

    print(f"Order lines without holiday coverage: {missing_holidays}")

    if missing_holidays > 0:
        print("WARNING: Source holiday calendar covers only 2023.")

    print(f"Order lines without holiday coverage: {missing_holidays}")

    if missing_holidays > 0:
        print("WARNING: Source holiday calendar covers only 2023.")

        print("\nCLV SEGMENT SUMMARY")

        latest.groupBy(
            "currency_code", "clv_segment"
        ).agg(
            F.count("*").alias("customers"),
            F.sum("historical_clv").alias("total_clv")
        ).show(truncate=False)

        print("\n" + "=" * 60)
        print("BUSINESS METRICS PIPELINE COMPLETED")
        print("=" * 60)
        print("Analytical datasets: 8")
        print("Revenue reconciliation: PASSED")
        print("Calendar matching: PASSED")
        print("Output:", OUTPUT)

except Exception as error:
    print("PIPELINE FAILED:", str(error))
    raise

finally:
    spark.stop()