import os
import re
import time
from operator import add

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("lab-rdd").master("local[*]").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR")


def section(title):
    print(f"\n=== {title} ===")


# partitions
section("RDD creation and partitions")
users_lines = sc.textFile("users.csv")
orders_lines = sc.textFile("orders.csv")
print("users partitions :", users_lines.getNumPartitions())
print("orders partitions:", orders_lines.getNumPartitions())
orders_repartitioned = orders_lines.repartition(8)
print("after repartition(8):", orders_repartitioned.getNumPartitions())
print("after coalesce(1)   :", orders_repartitioned.coalesce(1).getNumPartitions())

# lineage
section("Lazy evaluation and lineage")
header = orders_lines.first()
orders_data = orders_lines.filter(lambda line: line != header and line.strip() != "")
print(orders_data.toDebugString().decode())
print("count #1:", orders_data.count())
print("count #2:", orders_data.count())

cached = orders_data.cache()
cached.count()  
print("count #3 (cached):", cached.count())
cached.unpersist()

#multiline address
section("The cost of no schema: the multiline address")
for line in users_lines.take(6):
    print(repr(line))
print("physical lines in users.csv:", users_lines.count())

UUID_AT_START = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
)
users_records = users_lines.filter(lambda line: UUID_AT_START.match(line) is not None)
print("user records (UUID at start):", users_records.count())


#manual parsing
section("Manual parsing of orders")


def parse_order(line):
    order_id, user_id, date, quantity, product = line.split(",")
    return {
        "order_id": order_id,
        "user_id": user_id,
        "date": date,
        "quantity": int(quantity),
        "product": product.strip().lower(),
    }


orders_rdd = orders_data.map(parse_order).cache()
print(orders_rdd.take(3))

#key-value RDDs
section("Total quantity per user: reduceByKey vs groupByKey")
user_quantity = orders_rdd.map(lambda o: (o["user_id"], o["quantity"])).reduceByKey(add)
print(user_quantity.take(5))

user_quantity_grouped = (
    orders_rdd.map(lambda o: (o["user_id"], o["quantity"]))
    .groupByKey()
    .mapValues(sum)
)
print(user_quantity_grouped.take(5))
assert dict(user_quantity.collect()) == dict(user_quantity_grouped.collect())
print("both aggregations give the same result")

#dedup
section("Manual deduplication")


def most_recent(order_a, order_b):
    return order_a if order_a["date"] > order_b["date"] else order_b


orders_dedup = (
    orders_rdd.map(lambda o: (o["order_id"], o))
    .reduceByKey(most_recent)
    .values()
)
print("orders before / after dedup:", orders_rdd.count(), orders_dedup.count())

# join
section("Joining orders with users")


def parse_user_for_join(line):
    fields = line.split(",")
    return fields[0], fields[1]  


users_kv = users_records.map(parse_user_for_join)
orders_kv = orders_rdd.map(lambda o: (o["user_id"], o))
enriched = orders_kv.join(users_kv)
print(enriched.take(3))
print("joined rows:", enriched.count())

#exercises
section("Exercise 1: aggregateByKey, (order_count, total_quantity) per user")
user_stats = orders_rdd.map(lambda o: (o["user_id"], o["quantity"])).aggregateByKey(
    (0, 0),
    lambda acc, q: (acc[0] + 1, acc[1] + q), 
    lambda a, b: (a[0] + b[0], a[1] + b[1]), 
)
user_avg = user_stats.mapValues(lambda s: round(s[1] / s[0], 2))
print(user_stats.take(3))
print(user_avg.take(3))

section("Exercise 2: leftOuterJoin with a fake user")
fake_order = (
    "fake-user-id",
    {"order_id": "fake-1", "user_id": "fake-user-id", "date": "2020-01-01",
     "quantity": 1, "product": "bread"},
)
orders_kv_fake = orders_kv.union(sc.parallelize([fake_order]))
left = orders_kv_fake.leftOuterJoin(users_kv)
orphans = left.filter(lambda kv: kv[1][1] is None)
print("orders without a matching user:", orphans.count()) 

section("Exercise 3: the same aggregation with the DataFrame API")
df = spark.read.csv("orders.csv", header=True, inferSchema=True)
df_quantity = df.groupBy("user_uuid").sum("quantity")
df_quantity.show(5)
df_quantity.explain()
print(user_quantity.toDebugString().decode())

section("Exercise 4: effect of cache()")
orders_data.map(parse_order).count() 
orders_rdd.unpersist()
for use_cache in (True, False):
    rdd = orders_data.map(parse_order)
    if use_cache:
        rdd = rdd.cache()
    uq = rdd.map(lambda o: (o["user_id"], o["quantity"])).reduceByKey(add)
    t0 = time.perf_counter()
    rdd.count()
    t1 = time.perf_counter()
    uq.count()
    t2 = time.perf_counter()
    print(f"cache={use_cache}: rdd.count() {t1 - t0:.3f}s, user_quantity.count() {t2 - t1:.3f}s")
    rdd.unpersist()

if os.environ.get("KEEP_UI"):
    input("Spark UI on http://localhost:4040 - press Enter to stop...")
spark.stop()
