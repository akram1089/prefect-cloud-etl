"""Quick Snowflake connection tester.

Usage:
  python -m flows.test_snowflake

This script loads `.env` (if present), connects to Snowflake using
the `SF_...` environment variables and prints the current database,
schema and Snowflake version. It is intended as a quick smoke test.
"""
import os
import sys
from dotenv import load_dotenv
import snowflake.connector


def main():
    load_dotenv()

    user = os.getenv("SF_USER")
    password = os.getenv("SF_PASSWORD")
    account = os.getenv("SF_ACCOUNT")
    database = os.getenv("SF_DATABASE")
    schema = os.getenv("SF_SCHEMA")
    warehouse = os.getenv("SF_WAREHOUSE")

    missing = [k for k, v in {
        "SF_USER": user,
        "SF_PASSWORD": password,
        "SF_ACCOUNT": account,
    }.items() if not v]

    if missing:
        print(f"Missing required environment variables: {missing}")
        print("Copy .env.example -> .env and fill credentials, or set environment variables.")
        return 2

    print("Connecting to Snowflake...")
    try:
        conn = snowflake.connector.connect(
            user=user,
            password=password,
            account=account,
            warehouse=warehouse,
            database=database,
            schema=schema,
        )
    except Exception as exc:
        print("Connection failed:", exc)
        return 3

    try:
        cs = conn.cursor()
        try:
            cs.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_VERSION()")
            row = cs.fetchone()
            print("CURRENT_DATABASE:", row[0])
            print("CURRENT_SCHEMA: ", row[1])
            print("SNOWFLAKE_VERSION:", row[2])
        except Exception as exc:
            # Try to fetch version alone if database/schema functions fail
            print("Could not fetch current database/schema; attempting version only...", exc)
            try:
                cs.execute("SELECT CURRENT_VERSION()")
                print("SNOWFLAKE_VERSION:", cs.fetchone()[0])
            except Exception as exc2:
                print("Failed to query Snowflake version:", exc2)
                return 4
        finally:
            cs.close()
    finally:
        conn.close()

    print("Snowflake smoke test completed successfully.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
