from pathlib import Path
from decimal import Decimal, ROUND_HALF_UP
import time

import pandas as pd

from db_connection import get_connection


# Project configuration
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data" / "processed"

BATCH_SIZE = 5000

TABLES = {
    "date_dimension": "date_dimension.csv",
    "order_items_enriched": "order_items_enriched.csv",
    "order_item_options": "order_item_options.csv",
}


def convert_value(value, sql_type):
    """Convert CSV values to SQL Server-compatible types."""

    if pd.isna(value) or str(value).strip() == "":
        return None

    if sql_type == "bit":
        value = str(value).strip().lower()

        if value in ("true", "1", "yes"):
            return 1

        if value in ("false", "0", "no"):
            return 0

        raise ValueError("Invalid Boolean value")

    if sql_type in ("int", "bigint", "smallint", "tinyint"):
        number = Decimal(str(value))

        if number != number.to_integral_value():
            raise ValueError("Invalid integer value")

        return int(number)

    if sql_type in ("decimal", "numeric", "money", "smallmoney"):
        return Decimal(str(value)).quantize(
            Decimal("0.0001"),
            rounding=ROUND_HALF_UP
        )

    if sql_type in ("float", "real"):
        return float(value)

    if sql_type == "date":
        return pd.Timestamp(value).date()

    if sql_type in ("datetime", "datetime2", "smalldatetime"):
        timestamp = pd.Timestamp(value)

        if timestamp.tzinfo is not None:
            timestamp = timestamp.tz_convert("UTC").tz_localize(None)

        return timestamp.to_pydatetime()

    return str(value)


def get_table_schema(cursor, table_name):
    """Retrieve column names and data types from SQL Server."""

    cursor.execute(
        """
        SELECT COLUMN_NAME, DATA_TYPE
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = 'staging'
          AND TABLE_NAME = ?
        ORDER BY ORDINAL_POSITION;
        """,
        table_name
    )

    return {
        row[0].lower(): (row[0], row[1])
        for row in cursor.fetchall()
    }


def load_table(connection, table_name, file_name):
    """Load one CSV file into its staging table."""

    start_time = time.time()
    file_path = DATA_DIR / file_name

    print("\n" + "=" * 60)
    print(f"Loading: {table_name}")
    print("=" * 60)

    # Preserve identifiers as strings
    df = pd.read_csv(
        file_path,
        dtype=str,
        keep_default_na=False
    )

    source_count = len(df)

    print(f"Source records: {source_count:,}")

    cursor = connection.cursor()

    try:
        schema = get_table_schema(cursor, table_name)

        if not schema:
            raise ValueError(f"Table not found: {table_name}")

        # Validate source columns against destination
        source_columns = [col.lower() for col in df.columns]

        if set(source_columns) != set(schema):
            raise ValueError(
                f"Column mismatch in {table_name}"
            )

        columns = [
            schema[col.lower()][0]
            for col in df.columns
        ]

        sql_types = [
            schema[col.lower()][1]
            for col in df.columns
        ]

        # Prevent accidental duplicate loads
        cursor.execute(
            f"SELECT COUNT(*) FROM staging.[{table_name}]"
        )

        existing_count = cursor.fetchone()[0]

        if existing_count != 0:
            raise ValueError(
                f"{table_name} already contains "
                f"{existing_count:,} records."
            )

        column_names = ", ".join(
            f"[{col}]" for col in columns
        )

        placeholders = ", ".join(
            ["?"] * len(columns)
        )

        insert_sql = f"""
            INSERT INTO staging.[{table_name}]
            ({column_names})
            VALUES ({placeholders})
        """

        cursor.fast_executemany = True

        loaded_count = 0

        # Batch processing
        for start in range(0, source_count, BATCH_SIZE):

            batch = df.iloc[start:start + BATCH_SIZE]

            records = []

            for row in batch.itertuples(index=False, name=None):

                converted_row = tuple(
                    convert_value(value, sql_type)
                    for value, sql_type in zip(row, sql_types)
                )

                records.append(converted_row)

            cursor.executemany(insert_sql, records)

            loaded_count += len(records)

            print(
                f"Loaded {loaded_count:,} / "
                f"{source_count:,}"
            )

        # Validate destination row count
        cursor.execute(
            f"SELECT COUNT(*) FROM staging.[{table_name}]"
        )

        target_count = cursor.fetchone()[0]

        if source_count != target_count:
            raise ValueError(
                f"Row count mismatch in {table_name}"
            )

        elapsed = time.time() - start_time

        print(f"Source count: {source_count:,}")
        print(f"Target count: {target_count:,}")
        print(f"Elapsed time: {elapsed:.2f} seconds")
        print("Validation passed.")

        return target_count

    finally:
        cursor.close()


def main():

    print("RESTAURANT DATA INGESTION PIPELINE")

    connection = get_connection()
    connection.autocommit = False

    total_loaded = 0

    try:

        for table_name, file_name in TABLES.items():

            total_loaded += load_table(
                connection,
                table_name,
                file_name
            )

        connection.commit()

        print("\n" + "=" * 60)
        print("PIPELINE COMPLETED SUCCESSFULLY")
        print(f"Total records loaded: {total_loaded:,}")
        print("=" * 60)

    except Exception:

        connection.rollback()

        print("\nPipeline failed.")
        print("All uncommitted changes rolled back.")

        raise

    finally:

        connection.close()


if __name__ == "__main__":
    main()