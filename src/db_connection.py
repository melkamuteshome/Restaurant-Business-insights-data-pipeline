import os
from pathlib import Path

import pyodbc
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


def get_connection():
    password = os.environ["DB_PASSWORD"].replace("}", "}}")

    connection_string = (
        f"DRIVER={{{os.environ['DB_DRIVER']}}};"
        f"SERVER={os.environ['DB_SERVER']},{os.environ['DB_PORT']};"
        f"DATABASE={os.environ['DB_NAME']};"
        f"UID={os.environ['DB_USER']};"
        f"PWD={{{password}}};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
        "Connection Timeout=30;"
    )

    return pyodbc.connect(connection_string)


if __name__ == "__main__":
    connection = get_connection()

    try:
        cursor = connection.cursor()

        cursor.execute("""
            SELECT
                DB_NAME(),
                SYSTEM_USER,
                GETDATE();
        """)

        result = cursor.fetchone()

        print("Connection successful!")
        print("Database:", result[0])
        print("Connected user:", result[1])
        print("Server time:", result[2])

    finally:
        connection.close()