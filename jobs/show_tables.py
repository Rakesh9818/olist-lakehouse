"""Look inside the warehouse.

  docker compose exec airflow /opt/airflow/spark_venv/bin/python /opt/airflow/jobs/show_tables.py
  docker compose exec airflow /opt/airflow/spark_venv/bin/python /opt/airflow/jobs/show_tables.py marts.dim_seller
"""
import sys

import duckdb

con = duckdb.connect("/opt/airflow/data/lake/warehouse.duckdb", read_only=True)

if len(sys.argv) > 1:
    table = sys.argv[1]
    print(con.sql(f"select count(*) as total_rows from {table}"))
    print(con.sql(f"select * from {table} limit 10"))
else:
    print(con.sql("""
        select table_schema, table_name, table_type
        from information_schema.tables
        order by table_schema, table_name
    """))
con.close()