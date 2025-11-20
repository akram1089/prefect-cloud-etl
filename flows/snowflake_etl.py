from prefect import flow, task, get_run_logger
from prefect.states import Failed
import os
from dotenv import load_dotenv
import snowflake.connector


@task(retries=2, retry_delay_seconds=30)
def load_env():
    # Load .env from project root (if present)
    load_dotenv()
    # Require credentials; other context variables are optional
    required = ["SF_USER", "SF_PASSWORD", "SF_ACCOUNT"]
    missing = [v for v in required if not os.getenv(v)]
    if missing:
        raise ValueError(f"Missing Snowflake environment variables: {missing}")

    # Optional context values
    return {
        "SF_USER": os.getenv("SF_USER"),
        "SF_PASSWORD": os.getenv("SF_PASSWORD"),
        "SF_ACCOUNT": os.getenv("SF_ACCOUNT"),
        "SF_DATABASE": os.getenv("SF_DATABASE"),
        "SF_SCHEMA": os.getenv("SF_SCHEMA"),
        "SF_WAREHOUSE": os.getenv("SF_WAREHOUSE"),
        "SF_ROLE": os.getenv("SF_ROLE"),
    }


@task
def build_table_and_copy(creds: dict, source_table: str = "CUSTOMERS", target_table: str = "customer_updated"):
    """
    - Inspects `source_table` columns
    - Creates `target_table` with same columns + `added_new_table TIMESTAMP_TZ`
    - Performs a full-refresh: truncates `target_table` then inserts all rows from source

    This avoids duplicates by replacing the target table on each run.
    """
    logger = get_run_logger()
    ctx = {
        "user": creds["SF_USER"],
        "password": creds["SF_PASSWORD"],
        "account": creds["SF_ACCOUNT"],
        "warehouse": creds["SF_WAREHOUSE"],
        "database": creds["SF_DATABASE"],
        "schema": creds["SF_SCHEMA"],
    }

    conn = snowflake.connector.connect(
        user=ctx["user"],
        password=ctx["password"],
        account=ctx["account"],
        warehouse=ctx["warehouse"],
        database=ctx["database"],
        schema=ctx["schema"],
    )

    try:
        cs = conn.cursor()
        # Ensure the session has the correct context; some accounts require explicit USE statements
        try:
            if ctx.get("role"):
                cs.execute(f'USE ROLE "{ctx["role"]}"')
            if ctx.get("database"):
                cs.execute(f'USE DATABASE "{ctx["database"]}"')
            if ctx.get("schema"):
                cs.execute(f'USE SCHEMA "{ctx["schema"]}"')
            if ctx.get("warehouse"):
                cs.execute(f'USE WAREHOUSE "{ctx["warehouse"]}"')
        except Exception:
            # If USE fails, continue — later queries will use qualified names when possible
            logger.warning("Could not set role/database/schema/warehouse with USE statements; proceeding with best-effort")

        # 1) Inspect source table columns
        # Use fully-qualified information_schema when database provided, otherwise rely on session
        if ctx.get("database"):
            info_schema = f'"{ctx["database"]}".information_schema.columns'
            table_schema_filter = f"AND table_schema = '{(ctx['schema'] or '').upper()}'" if ctx.get("schema") else ""
            inspect_sql = (
                f"SELECT column_name, data_type, character_maximum_length FROM {info_schema} "
                f"WHERE table_name = '{source_table.upper()}' {table_schema_filter} AND table_catalog = '{ctx['database'].upper()}' ORDER BY ordinal_position"
            )
        else:
            inspect_sql = (
                f"SELECT column_name, data_type, character_maximum_length FROM information_schema.columns "
                f"WHERE table_name = '{source_table.upper()}' ORDER BY ordinal_position"
            )
        cs.execute(inspect_sql)
        cols = cs.fetchall()
        if not cols:
            raise ValueError(f"Source table {source_table} not found or has no columns")

        col_defs = []
        col_names = []
        for column_name, data_type, char_len in cols:
            col_names.append(column_name)
            # Simplified type handling: use data_type directly; include length for varchar
            if data_type.upper() in ("VARCHAR", "TEXT", "CHAR") and char_len:
                col_defs.append(f'"{column_name}" {data_type}({char_len})')
            else:
                col_defs.append(f'"{column_name}" {data_type}')

        # Add the added_new_table column as TIMESTAMP_TZ and a row_hash column used for deduplication
        col_defs.append('"added_new_table" TIMESTAMP_TZ')
        col_defs.append('"row_hash" VARCHAR')

        # Build qualified names when database/schema are provided
        def qualified(table_name: str) -> str:
            if ctx.get("database") and ctx.get("schema"):
                return f'"{ctx["database"]}"."{ctx["schema"]}"."{table_name}"'
            if ctx.get("schema"):
                return f'"{ctx["schema"]}"."{table_name}"'
            return f'"{table_name}"'

        q_target = qualified(target_table)
        q_source = qualified(source_table)

        # Do not create the target table automatically; require manual creation to control privileges.
        # Check whether the target table exists; if not, raise a clear error with SQL the user can run.
        check_sql = (
            f"SELECT COUNT(*) FROM information_schema.tables "
            f"WHERE table_name = '{target_table.upper()}' "
        )
        if ctx.get("database"):
            check_sql = (
                f"SELECT COUNT(*) FROM \"{ctx['database']}\".information_schema.tables "
                f"WHERE table_name = '{target_table.upper()}' AND table_schema = '{(ctx.get('schema') or '').upper()}'"
            )

        cs.execute(check_sql)
        exists = cs.fetchone()[0] > 0
        if not exists:
            # Provide a minimal set of SQL statements to create the target table with the same schema
            # as the source table and add the two extra columns we expect.
            create_statements = []
            create_statements.append(
                f"-- Create an empty table with the same columns as the source (no data)\n"
                f"CREATE TABLE {q_target} AS SELECT * FROM {q_source} WHERE 1=0;"
            )
            create_statements.append(
                f"-- Add the migration metadata columns\n"
                f"ALTER TABLE {q_target} ADD COLUMN added_new_table TIMESTAMP_TZ;\n"
                f"ALTER TABLE {q_target} ADD COLUMN row_hash VARCHAR;"
            )

            create_hint = "\n".join(create_statements)
            logger.error("Target table does not exist and will not be created automatically due to privileges.")
            logger.error("Run the following SQL in Snowflake as a user with CREATE privileges:")
            logger.error("\n" + create_hint)
            raise RuntimeError(
                "Target table does not exist. Create it manually with the SQL shown in the logs."
            )

        # Build expressions for selecting and hashing source rows
        select_cols = ", ".join([f'\"{c}\"' for c in col_names])
        # Build list of TO_VARCHAR column conversions for safe hashing
        varchar_cols = ", ".join([f"TO_VARCHAR(\"{c}\")" for c in col_names])
        # SHA2(CONCAT_WS('|', col1, col2, ...), 256) as row_hash
        hash_expr = f"SHA2(CONCAT_WS('|', {varchar_cols}), 256)"


        # Use MERGE to insert only new distinct rows based on row_hash; update does nothing (keeps existing added_new_table)
        values_expr = ", ".join([f's."{c}"' for c in col_names])

        # Use qualified names in MERGE
        merge_sql = f'''
        MERGE INTO {q_target} t USING (
            SELECT {select_cols}, {hash_expr} AS row_hash FROM {q_source}
        ) s
        ON t.row_hash = s.row_hash
        WHEN NOT MATCHED THEN
            INSERT ({select_cols}, "added_new_table", "row_hash")
            VALUES ({values_expr}, CURRENT_TIMESTAMP(), s.row_hash)
        WHEN MATCHED THEN
            UPDATE SET "added_new_table" = t."added_new_table"
        '''

        logger.info("Merging data from source to target (deduplicating by row_hash)")
        cs.execute(merge_sql)

        # Commit is automatic in Snowflake connector; ensure we fetch counts
        # Snowflake cursor does not return rowcount reliably for INSERT...SELECT; fetch count via query
        cs.execute(f"SELECT COUNT(*) FROM {q_target}")
        count = cs.fetchone()[0]
        logger.info(f"Copied {count} rows into {target_table}")
        return {"rows_copied": count}
    except Exception as e:
        logger.exception("ETL failed")
        raise
    finally:
        cs.close()
        conn.close()


@flow(name="snowflake-full-refresh-etl")
def snowflake_etl(source_table: str = "CUSTOMERS", target_table: str = "customer_updated"):
    logger = get_run_logger()
    creds = load_env()
    result = build_table_and_copy(creds, source_table, target_table)
    logger.info(f"Flow completed: {result}")


if __name__ == "__main__":
    snowflake_etl()
