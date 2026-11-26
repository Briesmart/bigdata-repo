import os
import sys

from pyspark.sql import SparkSession

STEP = sys.argv[1] if len(sys.argv) > 1 else "dev"
POLARIS_PRINCIPAL = {"dev-check": "dev", "cleanup": "dev"}.get(STEP, STEP)
POLARIS_CREDENTIAL = os.environ[f"POLARIS_{POLARIS_PRINCIPAL.upper()}_CREDENTIAL"]

BUCKET = os.environ.get("LAB_BUCKET_NAME", os.environ["KUBERNETES_NAMESPACE"])
POLARIS_URI = os.environ.get("POLARIS_URI", "http://polaris:8181")
POLARIS_CATALOG = os.environ.get("POLARIS_CATALOG", BUCKET)
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"

spark = (
    SparkSession.builder.appName(f"lab-polaris-{STEP}")
    .master("local[*]")
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config("spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_REGION", "us-east-1"))
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.jars.packages", ICEBERG_PACKAGE)
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.polaris.type", "rest")
    .config("spark.sql.catalog.polaris.uri", f"{POLARIS_URI}/api/catalog")
    .config("spark.sql.catalog.polaris.warehouse", POLARIS_CATALOG)
    .config("spark.sql.catalog.polaris.credential", POLARIS_CREDENTIAL)
    .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
    .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("Polaris principal:", POLARIS_PRINCIPAL, "| step:", STEP)
assert spark.sparkContext.getConf().get("spark.hadoop.fs.s3.impl", None) == "org.apache.hadoop.fs.s3a.S3AFileSystem"


def show(query, n=20):
    spark.sql(query).show(n, truncate=False)


def expect_denied(label, query):
    try:
        spark.sql(query).collect()
        print(f"!! {label}: AUTORISÉ (inattendu)")
    except Exception as err:
        first_line = str(getattr(err, "java_exception", err)).strip().splitlines()[0]
        print(f"OK {label}: refusé -> {type(err).__name__}: {first_line[:300]}")


def columns(table):
    return [f.name for f in spark.table(table).schema.fields]


if STEP == "dev":
    show("SHOW NAMESPACES IN lab")
    show("SHOW NAMESPACES IN polaris")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.silver")
    if not spark.catalog.tableExists("polaris.silver.orders"):
        metadata_file = spark.sql(
            "SELECT file FROM lab.silver.orders.metadata_log_entries ORDER BY timestamp DESC LIMIT 1"
        ).collect()[0]["file"]
        print("register:", metadata_file)
        show(f"""
            CALL polaris.system.register_table(
              table => 'silver.orders',
              metadata_file => '{metadata_file}'
            )
        """)
    show("SELECT count(*) AS orders FROM polaris.silver.orders")
    show("SHOW TABLES IN polaris.silver")
    show("SELECT snapshot_id, operation, committed_at FROM polaris.silver.orders.snapshots")

    stg_users = spark.table("lab.silver.users")
    stg_users.writeTo("polaris.silver.users").createOrReplace()
    show("SELECT count(*) AS users FROM polaris.silver.users")

    if "country" not in columns("polaris.silver.users"):
        spark.sql("ALTER TABLE polaris.silver.users ADD COLUMN country STRING")
    show("DESCRIBE polaris.silver.users")
    show("SELECT file FROM polaris.silver.users.metadata_log_entries ORDER BY timestamp")

    show("SELECT snapshot_id, operation FROM polaris.silver.users.snapshots")
    spark.sql("ALTER TABLE polaris.silver.users DROP COLUMN country")
    show("DESCRIBE polaris.silver.users")
    show("SELECT snapshot_id, operation FROM polaris.silver.users.snapshots")
    show("SELECT file FROM polaris.silver.users.metadata_log_entries ORDER BY timestamp")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.gold")
    spark.sql("""
        CREATE OR REPLACE TABLE polaris.gold.reader_test AS
        SELECT product, count(*) AS orders FROM polaris.silver.orders GROUP BY product
    """)
    show("SHOW TABLES IN polaris.gold")

elif STEP == "analyst":
    show("SHOW TABLES IN polaris.silver")
    show("SELECT product, count(*) FROM polaris.silver.orders GROUP BY product")
    expect_denied("INSERT orders", "INSERT INTO polaris.silver.orders SELECT * FROM polaris.silver.orders LIMIT 1")
    expect_denied("ALTER users", "ALTER TABLE polaris.silver.users ADD COLUMN phone STRING")

elif STEP == "dev-check":
    show("SELECT snapshot_id, operation, committed_at FROM polaris.silver.orders.snapshots ORDER BY committed_at")

elif STEP == "silver_reader":
    show("SHOW TABLES IN polaris.silver")
    show("SELECT count(*) AS orders FROM polaris.silver.orders")
    expect_denied("SHOW TABLES gold", "SHOW TABLES IN polaris.gold")
    expect_denied("SELECT gold", "SELECT * FROM polaris.gold.reader_test")
    expect_denied("INSERT silver", "INSERT INTO polaris.silver.orders SELECT * FROM polaris.silver.orders LIMIT 1")

elif STEP == "cleanup":
    spark.sql("DROP TABLE IF EXISTS polaris.gold.reader_test")
    spark.sql("DROP NAMESPACE IF EXISTS polaris.gold")
    show("SHOW NAMESPACES IN polaris")

else:
    sys.exit(f"étape inconnue : {STEP}")

spark.stop()
