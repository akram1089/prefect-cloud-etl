"""List Snowflake account info to diagnose authorization errors.

Usage:
  python -m flows.list_snowflake_info

This prints current role, account, database, schema, warehouse and lists
available databases and roles. If `SF_ROLE` is set it will attempt to `USE ROLE`.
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
    role = os.getenv("SF_ROLE")
    database = os.getenv("SF_DATABASE")
    schema = os.getenv("SF_SCHEMA")
    warehouse = os.getenv("SF_WAREHOUSE")

    missing = [k for k, v in {"SF_USER": user, "SF_PASSWORD": password, "SF_ACCOUNT": account}.items() if not v]
    if missing:
        print("Missing required environment variables:", missing)
        return 2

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
            # Optionally set role
            if role:
                try:
                    cs.execute(f'USE ROLE "{role}"')
                    print(f"Switched to role: {role}")
                except Exception as e:
                    print(f"Could not switch to role {role}:", e)

            cs.execute("SELECT CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE(), CURRENT_ACCOUNT()")
            row = cs.fetchone()
            print("CURRENT_ROLE:", row[0])
            print("CURRENT_DATABASE:", row[1])
            print("CURRENT_SCHEMA:", row[2])
            print("CURRENT_WAREHOUSE:", row[3])
            print("CURRENT_ACCOUNT:", row[4])

            print("\nSHOW DATABASES (may include databases you cannot access fully):")
            cs.execute("SHOW DATABASES")
            for r in cs.fetchall():
                # SHOW DATABASES returns many columns; print the name and owner columns if present
                print(r)

            print("\nSHOW ROLES:")
            cs.execute("SHOW ROLES")
            for r in cs.fetchall():
                print(r)

            if role:
                print(f"\nSHOW GRANTS TO ROLE {role}:")
                try:
                    cs.execute(f"SHOW GRANTS TO ROLE \"{role}\"")
                    for r in cs.fetchall():
                        print(r)
                except Exception as e:
                    print("Could not show grants for role:", e)

        except Exception as exc:
            print("Error querying Snowflake:", exc)
            return 4
        finally:
            cs.close()
    finally:
        conn.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
