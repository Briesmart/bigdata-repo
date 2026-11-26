import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ.setdefault("LAB_BUCKET_NAME", os.environ["KUBERNETES_NAMESPACE"])
BUCKET = os.environ["LAB_BUCKET_NAME"]
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"

spark = (
    SparkSession.builder.appName("lab-iceberg")
    .master("local[*]")
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.jars.packages", ICEBERG_PACKAGE)
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

def show(query, n=20):
    spark.sql(query).show(n, truncate=False)

show("SHOW NAMESPACES IN lab")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.silver")
if not spark.catalog.tableExists("lab.silver.orders"):
    spark.read.parquet(f"s3a://{BUCKET}/silver/spark/orders.parquet").writeTo("lab.silver.orders").createOrReplace()

show("SELECT count(*) AS orders, sum(quantity) AS quantity FROM lab.silver.orders")

show("SELECT * FROM lab.silver.orders.snapshots")
show("SELECT file_path, file_format, record_count, file_size_in_bytes FROM lab.silver.orders.files")
show("SELECT * FROM lab.silver.orders.metadata_log_entries")

stg_orders = spark.table("lab.silver.orders")
stg_orders.show(5)
new_orders = stg_orders.limit(3).withColumn("order_id", F.expr("uuid()"))
new_orders.writeTo("lab.silver.orders").append()

show("SELECT snapshot_id, operation, committed_at FROM lab.silver.orders.snapshots ORDER BY committed_at")
show("SELECT count(*) FROM lab.silver.orders")
show("SELECT file_path, record_count FROM lab.silver.orders.files")

snapshots = spark.sql("SELECT snapshot_id FROM lab.silver.orders.snapshots ORDER BY committed_at").collect()
print(snapshots)
first_snapshot = snapshots[0]["snapshot_id"]
show(f"SELECT count(*) AS first_version FROM lab.silver.orders VERSION AS OF {first_snapshot}")
show("SELECT count(*) AS current_version FROM lab.silver.orders")

columns = [f.name for f in spark.table("lab.silver.orders").schema.fields]
if "source" not in columns:
    spark.sql("ALTER TABLE lab.silver.orders ADD COLUMN source STRING")
show("DESCRIBE lab.silver.orders")
spark.sql("""
    INSERT INTO lab.silver.orders
    SELECT order_id, user_id, ordered_at, quantity, product, 'spark'
    FROM lab.silver.orders
    LIMIT 1
""")
show("SELECT source, count(*) FROM lab.silver.orders GROUP BY source")
show("SELECT snapshot_id, operation, committed_at FROM lab.silver.orders.snapshots ORDER BY committed_at")
show("SELECT file_path, record_count FROM lab.silver.orders.files")

if not spark.catalog.tableExists("lab.silver.users"):
    spark.read.parquet(f"s3a://{BUCKET}/silver/spark/users.parquet").writeTo("lab.silver.users").createOrReplace()
spark.table("lab.silver.users").writeTo("lab.silver.users_ex").createOrReplace()
show("SELECT count(*) AS users FROM lab.silver.users_ex")

new_users = (
    spark.table("lab.silver.users_ex")
    .limit(5)
    .withColumn("user_id", F.expr("uuid()"))
    .withColumn("username", F.concat(F.col("username"), F.lit("_batch2")))
)
new_users.writeTo("lab.silver.users_ex").append()
show("SELECT snapshot_id, operation, committed_at, summary['added-records'] AS added "
     "FROM lab.silver.users_ex.snapshots ORDER BY committed_at")

users_snaps = spark.sql("SELECT snapshot_id FROM lab.silver.users_ex.snapshots ORDER BY committed_at").collect()
show(f"SELECT count(*) AS before_append FROM lab.silver.users_ex VERSION AS OF {users_snaps[0]['snapshot_id']}")
show("SELECT count(*) AS after_append FROM lab.silver.users_ex")

if "country" not in [f.name for f in spark.table("lab.silver.users_ex").schema.fields]:
    spark.sql("ALTER TABLE lab.silver.users_ex ADD COLUMN country STRING")
spark.sql("""
    INSERT INTO lab.silver.users_ex
    SELECT uuid(), concat(username, '_us'), name, sex, email, birthdate, street, city, state, zip_code, 'US'
    FROM lab.silver.users_ex
    LIMIT 2
""")
show("SELECT country, count(*) FROM lab.silver.users_ex GROUP BY country")
show("SELECT * FROM lab.silver.users_ex.metadata_log_entries")

for table in ("orders", "users_ex"):
    print(f"--- lab.silver.{table}")
    show(f"SELECT content, file_path, record_count FROM lab.silver.{table}.files")
    show(f"SELECT path, added_data_files_count FROM lab.silver.{table}.manifests")

spark.stop()
