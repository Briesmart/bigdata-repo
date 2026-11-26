from trino_sql import explain, show, sql

show("SELECT version()", "version")

show("SHOW CATALOGS", "catalogs")
show("SHOW SCHEMAS FROM lakehouse", "schemas")
show("SHOW TABLES FROM lakehouse.silver", "silver tables")
show("DESCRIBE lakehouse.silver.orders", "orders")
show("DESCRIBE lakehouse.silver.users", "users")

show("SELECT count(*) AS orders FROM lakehouse.silver.orders", "orders count")
show("SELECT count(*) AS users FROM lakehouse.silver.users", "users count")
show("""
    SELECT state, count(*) AS users, count_if(city IS NULL) AS missing_city
    FROM lakehouse.silver.users
    GROUP BY state
    ORDER BY users DESC
    LIMIT 10
""", "users by state")
orphans = show("""
    SELECT count(*) AS orphan_orders
    FROM lakehouse.silver.orders AS o
    LEFT JOIN lakehouse.silver.users AS u ON u.user_id = o.user_id
    WHERE u.user_id IS NULL
""", "orphan orders")
duplicates = show("""
    SELECT count(*) - count(DISTINCT order_id) AS duplicated_order_ids
    FROM lakehouse.silver.orders
""", "duplicated order_id (unique test)")

show("""
    SELECT snapshot_id, committed_at, operation
    FROM lakehouse.silver."orders$snapshots"
    ORDER BY committed_at
""", "orders$snapshots")
show("""
    SELECT file_path, file_format, record_count, file_size_in_bytes
    FROM lakehouse.silver."orders$files"
""", "orders$files")
show('SELECT * FROM lakehouse.silver."orders$history"', "orders$history")
show('SELECT path, added_data_files_count, existing_data_files_count FROM lakehouse.silver."orders$manifests"',
     "orders$manifests")

JOIN_QUERY = """
    SELECT u.state, count(*) AS orders
    FROM lakehouse.silver.orders AS o
    JOIN lakehouse.silver.users  AS u ON u.user_id = o.user_id
    GROUP BY u.state
"""
explain(f"EXPLAIN (TYPE DISTRIBUTED) {JOIN_QUERY}", "EXPLAIN DISTRIBUTED")
explain(f"EXPLAIN ANALYZE {JOIN_QUERY}", "EXPLAIN ANALYZE")
try:
    show("""
        SELECT query_id, state,
               date_diff('millisecond', created, coalesce("end", current_timestamp)) AS elapsed_ms,
               substr(query, 1, 60) AS query
        FROM system.runtime.queries
        ORDER BY created DESC
        LIMIT 5
    """, "system.runtime.queries")
except Exception as err:
    print("system.runtime.queries refusé -> utiliser l'UI :", err)

sql("CREATE SCHEMA IF NOT EXISTS lakehouse.gold")
show("SHOW SCHEMAS FROM lakehouse", "schemas (gold must be present)")

for table in ("orders_by_state_month", "top_products", "user_activity"):
    sql(f"DROP TABLE IF EXISTS lakehouse.gold.{table}")

show("""
    CREATE TABLE lakehouse.gold.orders_by_state_month AS
    SELECT
        u.state,
        date_trunc('month', o.ordered_at) AS month,
        count(*)                          AS orders,
        sum(o.quantity)                   AS units,
        count(DISTINCT o.user_id)         AS buyers
    FROM lakehouse.silver.orders AS o
    JOIN lakehouse.silver.users  AS u ON u.user_id = o.user_id
    GROUP BY 1, 2
""", "CTAS orders_by_state_month (rows written)")
show("SELECT * FROM lakehouse.gold.orders_by_state_month ORDER BY month, state LIMIT 10")

show("""
    CREATE TABLE lakehouse.gold.top_products AS
    SELECT
        product,
        count(*)      AS orders,
        sum(quantity) AS units,
        rank() OVER (ORDER BY sum(quantity) DESC) AS units_rank
    FROM lakehouse.silver.orders
    GROUP BY product
""", "CTAS top_products")
show("SELECT * FROM lakehouse.gold.top_products ORDER BY units_rank LIMIT 10")

show("""
    CREATE TABLE lakehouse.gold.user_activity AS
    SELECT
        u.user_id,
        u.state,
        date_diff('year', u.birthdate, current_date) AS age,
        count(o.order_id)            AS orders,
        coalesce(sum(o.quantity), 0) AS units,
        min(o.ordered_at)            AS first_order_at,
        max(o.ordered_at)            AS last_order_at
    FROM lakehouse.silver.users AS u
    LEFT JOIN lakehouse.silver.orders AS o ON o.user_id = u.user_id
    GROUP BY u.user_id, u.state, u.birthdate
""", "CTAS user_activity")
show("SELECT * FROM lakehouse.gold.user_activity ORDER BY orders DESC LIMIT 10")

show("SHOW TABLES FROM lakehouse.gold", "gold tables")
show('SELECT file_path, record_count, file_size_in_bytes FROM lakehouse.gold."top_products$files"',
     "top_products$files")

silver_units = sql("SELECT sum(quantity) AS v FROM lakehouse.silver.orders").iloc[0, 0]
gold_units = sql("SELECT sum(units) AS v FROM lakehouse.gold.orders_by_state_month").iloc[0, 0]
product_units = sql("SELECT sum(units) AS v FROM lakehouse.gold.top_products").iloc[0, 0]
assert silver_units == gold_units, (silver_units, gold_units)
assert silver_units == product_units, (silver_units, product_units)

silver_users = sql("SELECT count(*) AS v FROM lakehouse.silver.users").iloc[0, 0]
gold_users = sql("SELECT count(*) AS v FROM lakehouse.gold.user_activity").iloc[0, 0]
silver_orders = sql("SELECT count(*) AS v FROM lakehouse.silver.orders").iloc[0, 0]
gold_orders = sql("SELECT sum(orders) AS v FROM lakehouse.gold.user_activity").iloc[0, 0]
assert silver_users == gold_users, (silver_users, gold_users)
assert silver_orders == gold_orders, (silver_orders, gold_orders)
print("\nValidation OK")

sql("DELETE FROM lakehouse.gold.top_products")
sql("""
    INSERT INTO lakehouse.gold.top_products
    SELECT product, count(*), sum(quantity), rank() OVER (ORDER BY sum(quantity) DESC)
    FROM lakehouse.silver.orders
    GROUP BY product
""")
show("""
    SELECT snapshot_id, committed_at, operation
    FROM lakehouse.gold."top_products$snapshots"
    ORDER BY committed_at
""", "top_products$snapshots after refresh")

first = sql("""
    SELECT snapshot_id FROM lakehouse.gold."top_products$snapshots" ORDER BY committed_at LIMIT 1
""").iloc[0, 0]
show(f"SELECT count(*) AS products FROM lakehouse.gold.top_products FOR VERSION AS OF {first}", "first version")
show("SELECT count(*) AS products FROM lakehouse.gold.top_products", "current version")
