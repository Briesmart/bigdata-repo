from trino_sql import conn, explain, show, sql

for table in ("fact_orders", "dim_user", "dim_product", "dim_date",
              "orders_by_state_month_part", "cohorts"):
    sql(f"DROP TABLE IF EXISTS lakehouse.gold.{table}")

sql("""
    CREATE TABLE lakehouse.gold.dim_user AS
    SELECT row_number() OVER (ORDER BY user_id) AS user_key,
           user_id, username, name, sex, birthdate, city, state, zip_code
    FROM lakehouse.silver.users
""")
sql("""
    CREATE TABLE lakehouse.gold.dim_product AS
    SELECT row_number() OVER (ORDER BY product) AS product_key, product
    FROM (SELECT DISTINCT product FROM lakehouse.silver.orders)
""")
first_day, last_day = sql("""
    SELECT CAST(min(ordered_at) AS date) AS first_day, CAST(max(ordered_at) AS date) AS last_day
    FROM lakehouse.silver.orders
""").iloc[0]
sql(f"""
    CREATE TABLE lakehouse.gold.dim_date AS
    SELECT
        CAST(date_format(CAST(d AS timestamp), '%Y%m%d') AS integer) AS date_key,
        d                                       AS full_date,
        year(d)                                 AS year,
        quarter(d)                              AS quarter,
        month(d)                                AS month,
        date_format(CAST(d AS timestamp), '%M') AS month_name,
        day_of_week(d)                          AS day_of_week,
        day_of_week(d) IN (6, 7)                AS is_weekend
    FROM UNNEST(sequence(DATE '{first_day}', DATE '{last_day}', INTERVAL '1' DAY)) AS t(d)
""")

sql("""
    CREATE TABLE lakehouse.gold.fact_orders AS
    SELECT
        o.order_id,
        u.user_key,
        p.product_key,
        CAST(date_format(o.ordered_at, '%Y%m%d') AS integer) AS date_key,
        o.ordered_at,
        o.quantity
    FROM lakehouse.silver.orders AS o
    LEFT JOIN lakehouse.gold.dim_user    AS u ON u.user_id = o.user_id
    LEFT JOIN lakehouse.gold.dim_product AS p ON p.product = o.product
""")
show("""
    SELECT 'dim_user' AS table_name, count(*) AS row_count FROM lakehouse.gold.dim_user
    UNION ALL SELECT 'dim_product', count(*) FROM lakehouse.gold.dim_product
    UNION ALL SELECT 'dim_date', count(*) FROM lakehouse.gold.dim_date
    UNION ALL SELECT 'fact_orders', count(*) FROM lakehouse.gold.fact_orders
""", "row counts")

show("""
    SELECT d.year, u.state, p.product, count(*) AS orders, sum(f.quantity) AS units
    FROM lakehouse.gold.fact_orders AS f
    JOIN lakehouse.gold.dim_date    AS d ON d.date_key    = f.date_key
    JOIN lakehouse.gold.dim_user    AS u ON u.user_key    = f.user_key
    JOIN lakehouse.gold.dim_product AS p ON p.product_key = f.product_key
    GROUP BY d.year, u.state, p.product
    ORDER BY units DESC
    LIMIT 10
""", "year x state x product")

star = show("""
    SELECT u.state, d.year, d.month, count(*) AS orders, sum(f.quantity) AS units,
           count(DISTINCT f.user_key) AS buyers
    FROM lakehouse.gold.fact_orders AS f
    JOIN lakehouse.gold.dim_date    AS d ON d.date_key = f.date_key
    JOIN lakehouse.gold.dim_user    AS u ON u.user_key = f.user_key
    GROUP BY u.state, d.year, d.month
""", "orders_by_state_month rebuilt from the star")
agg = sql("""
    SELECT state, year(month) AS year, month(month) AS month, orders, units, buyers
    FROM lakehouse.gold.orders_by_state_month
""")
key = ["state", "year", "month"]
merged = star.merge(agg, on=key, suffixes=("_star", "_agg"), how="outer", indicator=True)
assert (merged["_merge"] == "both").all()
for col in ("orders", "units", "buyers"):
    assert (merged[f"{col}_star"] == merged[f"{col}_agg"]).all(), col
print("star == orders_by_state_month : OK")

silver_orders = sql("SELECT count(*) AS v FROM lakehouse.silver.orders").iloc[0, 0]
fact_orders = sql("SELECT count(*) AS v FROM lakehouse.gold.fact_orders").iloc[0, 0]
silver_units = sql("SELECT sum(quantity) AS v FROM lakehouse.silver.orders").iloc[0, 0]
fact_units = sql("SELECT sum(quantity) AS v FROM lakehouse.gold.fact_orders").iloc[0, 0]
assert silver_orders == fact_orders, f"{silver_orders} != {fact_orders}"
assert silver_units == fact_units, f"{silver_units} != {fact_units}"
unmatched = sql("""
    SELECT count(*) AS v
    FROM lakehouse.gold.fact_orders AS f
    LEFT JOIN lakehouse.gold.dim_user    AS u ON u.user_key    = f.user_key
    LEFT JOIN lakehouse.gold.dim_product AS p ON p.product_key = f.product_key
    LEFT JOIN lakehouse.gold.dim_date    AS d ON d.date_key    = f.date_key
    WHERE u.user_key IS NULL OR p.product_key IS NULL OR d.date_key IS NULL
""").iloc[0, 0]
assert unmatched == 0, f"{unmatched} orders without a complete dimension row"

for check, query in {
    "dim_user.user_id unique": "SELECT count(*) - count(DISTINCT user_id) FROM lakehouse.gold.dim_user",
    "dim_product.product unique": "SELECT count(*) - count(DISTINCT product) FROM lakehouse.gold.dim_product",
    "fact grain = order_id": "SELECT count(*) - count(DISTINCT order_id) FROM lakehouse.gold.fact_orders",
    "fact vs silver (except)": """
        SELECT count(*) FROM (
            SELECT order_id, user_id, product, ordered_at, quantity FROM lakehouse.silver.orders
            EXCEPT
            SELECT f.order_id, u.user_id, p.product, f.ordered_at, f.quantity
            FROM lakehouse.gold.fact_orders f
            JOIN lakehouse.gold.dim_user u ON u.user_key = f.user_key
            JOIN lakehouse.gold.dim_product p ON p.product_key = f.product_key)""",
}.items():
    print(f"{check:<28} -> {sql(query).iloc[0, 0]}")
print("Validation OK")

sql("""
    CREATE TABLE lakehouse.gold.orders_by_state_month_part
    WITH (partitioning = ARRAY['month(month)'])
    AS SELECT * FROM lakehouse.gold.orders_by_state_month
""")
show('SELECT partition, record_count, file_path FROM lakehouse.gold."orders_by_state_month_part$files"',
     "Ex1 partitioned files")
show('SELECT record_count, file_path FROM lakehouse.gold."orders_by_state_month$files"',
     "Ex1 unpartitioned files")
FILTER = "WHERE month = TIMESTAMP '2020-03-01 00:00:00 UTC'"
explain(f"EXPLAIN ANALYZE SELECT sum(units) FROM lakehouse.gold.orders_by_state_month {FILTER}",
        "Ex1 EXPLAIN ANALYZE unpartitioned")
explain(f"EXPLAIN ANALYZE SELECT sum(units) FROM lakehouse.gold.orders_by_state_month_part {FILTER}",
        "Ex1 EXPLAIN ANALYZE partitioned")

sql("""
    CREATE TABLE lakehouse.gold.cohorts AS
    SELECT
        (year(u.birthdate) / 10) * 10                      AS birth_decade,
        count(DISTINCT u.user_id)                          AS users,
        count(o.order_id)                                  AS orders,
        CAST(sum(o.quantity) AS double) / nullif(count(o.order_id), 0) AS avg_units_per_order
    FROM lakehouse.silver.users AS u
    LEFT JOIN lakehouse.silver.orders AS o ON o.user_id = u.user_id
    GROUP BY 1
""")
show("SELECT * FROM lakehouse.gold.cohorts ORDER BY birth_decade", "Ex2 cohorts")

show('SELECT snapshot_id, operation, committed_at FROM lakehouse.gold."top_products$snapshots" ORDER BY committed_at',
     "Ex4 snapshots before optimize")
show('SELECT file_path, record_count FROM lakehouse.gold."top_products$files"', "Ex4 files before optimize")
sql("ALTER TABLE lakehouse.gold.top_products EXECUTE optimize")
show('SELECT snapshot_id, operation, committed_at FROM lakehouse.gold."top_products$snapshots" ORDER BY committed_at',
     "Ex4 snapshots after optimize")
show('SELECT file_path, record_count FROM lakehouse.gold."top_products$files"', "Ex4 files after optimize")

before = sql("""
    SELECT snapshot_id FROM lakehouse.gold."orders_by_state_month$snapshots"
    ORDER BY committed_at DESC LIMIT 1
""").iloc[0, 0]
sql("""
    INSERT INTO lakehouse.silver.orders (order_id, user_id, ordered_at, quantity, product)
    SELECT CAST(uuid() AS varchar), user_id, ordered_at, quantity, product
    FROM lakehouse.silver.orders
    LIMIT 1
""")
sql("""
    MERGE INTO lakehouse.gold.orders_by_state_month AS t
    USING (
        SELECT u.state, date_trunc('month', o.ordered_at) AS month,
               count(*) AS orders, sum(o.quantity) AS units, count(DISTINCT o.user_id) AS buyers
        FROM lakehouse.silver.orders AS o
        JOIN lakehouse.silver.users  AS u ON u.user_id = o.user_id
        GROUP BY 1, 2
    ) AS s
    ON t.state = s.state AND t.month = s.month
    WHEN MATCHED AND (t.orders <> s.orders OR t.units <> s.units OR t.buyers <> s.buyers)
        THEN UPDATE SET orders = s.orders, units = s.units, buyers = s.buyers
    WHEN NOT MATCHED
        THEN INSERT (state, month, orders, units, buyers)
             VALUES (s.state, s.month, s.orders, s.units, s.buyers)
""")
show('SELECT snapshot_id, operation, committed_at FROM lakehouse.gold."orders_by_state_month$snapshots" '
     'ORDER BY committed_at', "Ex3 snapshots after MERGE")
show(f"""
    SELECT 'before' AS version, sum(orders) AS orders, sum(units) AS units
    FROM lakehouse.gold.orders_by_state_month FOR VERSION AS OF {before}
    UNION ALL
    SELECT 'after', sum(orders), sum(units) FROM lakehouse.gold.orders_by_state_month
""", "Ex3 time travel")

conn.close()
