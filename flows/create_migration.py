"""Create migration: build `customer_updated` from `CUSTOMERS`.

Usage:
  python -m flows.create_migration [--source CUSTOMERS] [--target customer_updated] [--drop] [--no-populate]

Behavior:
- Connects using `SF_...` env vars (see `.env.example`).
- Creates target table as `CREATE TABLE <target> AS SELECT * FROM <source> WHERE 1=0;`
- Adds `added_new_table TIMESTAMP_TZ` and `row_hash VARCHAR` columns.
- Optionally populates `row_hash` for existing rows by hashing all columns.

Run this as a user/role with CREATE/ALTER privileges in the target schema.
"""
import argparse
import os
import sys
from dotenv import load_dotenv
import snowflake.connector


def load_creds():
    load_dotenv()
    user = os.getenv("SF_USER")
    password = os.getenv("SF_PASSWORD")
    account = os.getenv("SF_ACCOUNT")
    database = os.getenv("SF_DATABASE")
    schema = os.getenv("SF_SCHEMA")
    warehouse = os.getenv("SF_WAREHOUSE")
    role = os.getenv("SF_ROLE")

    missing = [k for k, v in {"SF_USER": user, "SF_PASSWORD": password, "SF_ACCOUNT": account}.items() if not v]
    if missing:
        print(f"Missing required environment variables: {missing}")
        sys.exit(2)

    return {
        "user": user,
        "password": password,
        "account": account,
        "database": database,
        "schema": schema,
        "warehouse": warehouse,
        "role": role,
    }


def qualified_name(database, schema, name):
    if database and schema:
        return f'"{database}"."{schema}"."{name}"'
    if schema:
        return f'"{schema}"."{name}"'
    return f'"{name}"'


def main():
    parser = argparse.ArgumentParser(description="Create migration target table from source")
    parser.add_argument("--source", default="CUSTOMERS", help="Source table name (default: CUSTOMERS)")
    parser.add_argument("--target", default="customer_updated", help="Target table name (default: customer_updated)")
    parser.add_argument("--drop", action="store_true", help="Drop existing target table before creating")
    parser.add_argument("--no-populate", action="store_true", help="Do not populate row_hash after creation")
    args = parser.parse_args()

    cfg = load_creds()

    conn = snowflake.connector.connect(
        user=cfg["user"],
        password=cfg["password"],
        account=cfg["account"],
        warehouse=cfg.get("warehouse"),
        database=cfg.get("database"),
        schema=cfg.get("schema"),
    )

    try:
        cs = conn.cursor()
        try:
            if cfg.get("role"):
                try:
                    cs.execute(f'USE ROLE "{cfg["role"]}"')
                    print(f"Using role {cfg['role']}")
                except Exception as e:
                    print("Warning: could not set role:", e)

            q_source = qualified_name(cfg.get("database"), cfg.get("schema"), args.source)
            q_target = qualified_name(cfg.get("database"), cfg.get("schema"), args.target)

            if args.drop:
                print(f"Dropping existing target if present: {q_target}")
                cs.execute(f"DROP TABLE IF EXISTS {q_target}")

            # Create target as a copy of source (include data).
            # If the target already exists and --drop was not provided, use CREATE OR REPLACE
            # so repeated runs don't fail with "object already exists" errors.
            if args.drop:
                create_ctas = f"CREATE TABLE {q_target} AS SELECT * FROM {q_source}"
            else:
                create_ctas = f"CREATE OR REPLACE TABLE {q_target} AS SELECT * FROM {q_source}"

            print("Executing:", create_ctas)
            cs.execute(create_ctas)

            # Add metadata columns
            alter_sql = (
                f"ALTER TABLE {q_target} ADD COLUMN IF NOT EXISTS added_new_table TIMESTAMP_TZ;",
                f"ALTER TABLE {q_target} ADD COLUMN IF NOT EXISTS row_hash VARCHAR;",
            )
            for s in alter_sql:
                print("Executing:", s)
                cs.execute(s)

            # Optionally populate row_hash using SHA2 over TO_VARCHAR of all columns
            if not args.no_populate:
                # Get columns from information_schema
                info_schema = f'"{cfg["database"]}".information_schema.columns' if cfg.get("database") else "information_schema.columns"
                schema_filter = f"AND lower(table_schema) = lower('{cfg['schema']}')" if cfg.get("schema") else ""
                cs.execute(
                    f"SELECT column_name FROM {info_schema} WHERE lower(table_name) = lower('{args.target}') {schema_filter} ORDER BY ordinal_position"
                )
                cols = [r[0] for r in cs.fetchall()]

                # Exclude the newly added columns from the hash
                hash_cols = [c for c in cols if c.lower() not in ("added_new_table", "row_hash")]
                if not hash_cols:
                    print("No columns to hash. Skipping row_hash population.")
                else:
                    to_varchar = ", ".join([f"TO_VARCHAR(\"{c}\")" for c in hash_cols])
                    update_sql = f"UPDATE {q_target} SET row_hash = SHA2(CONCAT_WS('|', {to_varchar}), 256)"
                    print("Populating row_hash with:", update_sql)
                    cs.execute(update_sql)

            print("Migration create completed successfully.")

        except Exception as exc:
            print("Error during migration create:", exc)
            raise
        finally:
            cs.close()
    finally:
        conn.close()


if __name__ == "__main__":
    main()
