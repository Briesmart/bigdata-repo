import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ.get("LAB_BUCKET_NAME", os.environ["KUBERNETES_NAMESPACE"])
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"

spark = (
    SparkSession.builder.appName("lab-trino-ex5")
    .master("local[*]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config("spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_REGION", "us-east-1"))
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.jars.packages", ICEBERG_PACKAGE)
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.polaris.type", "rest")
    .config("spark.sql.catalog.polaris.uri", f"{os.environ.get('POLARIS_URI', 'http://polaris:8181')}/api/catalog")
    .config("spark.sql.catalog.polaris.warehouse", os.environ.get("POLARIS_CATALOG", BUCKET))
    .config("spark.sql.catalog.polaris.credential", os.environ["POLARIS_DEV_CREDENTIAL"])
    .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
    .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

orders = spark.table("polaris.silver.orders")
users = spark.table("polaris.silver.users")
spark_agg = (
    orders.alias("o")
    .join(users.alias("u"), F.col("u.user_id") == F.col("o.user_id"))
    .groupBy(F.col("u.state").alias("state"), F.date_trunc("month", "o.ordered_at").alias("month"))
    .agg(
        F.count("*").alias("orders"),
        F.sum("o.quantity").alias("units"),
        F.countDistinct("o.user_id").alias("buyers"),
    )
)
trino_agg = spark.table("polaris.gold.orders_by_state_month")

print("rows  spark:", spark_agg.count(), "| trino:", trino_agg.count())
print("diff spark - trino:", spark_agg.exceptAll(trino_agg.select(*spark_agg.columns)).count())
print("diff trino - spark:", trino_agg.select(*spark_agg.columns).exceptAll(spark_agg).count())
spark_agg.orderBy("month", "state").show(10, truncate=False)

spark.stop()
