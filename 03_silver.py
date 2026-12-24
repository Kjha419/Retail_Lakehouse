# Databricks notebook source
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CHECKPOINTS = "/Volumes/workspace/retail_bronze/checkpoints"

def latest(df, key):
    w = Window.partitionBy(key).orderBy(F.col("updated_at").desc())
    return df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

def upsert_orders(batch_df, batch_id):
    typed = batch_df.selectExpr(
        "try_cast(order_id AS BIGINT) AS order_id",
        "try_cast(customer_id AS BIGINT) AS customer_id",
        "try_cast(product_id AS BIGINT) AS product_id",
        "try_cast(quantity AS INT) AS quantity",
        "try_cast(order_ts AS TIMESTAMP) AS order_ts",
        "status",
        "try_cast(updated_at AS TIMESTAMP) AS updated_at")

    valid = F.expr("""coalesce(order_id IS NOT NULL AND customer_id IS NOT NULL
        AND product_id IS NOT NULL AND quantity > 0 AND order_ts IS NOT NULL
        AND updated_at IS NOT NULL, false)""")

    (typed.filter(~valid).write.mode("append")
        .option("txnAppId", "orders_quarantine").option("txnVersion", batch_id)
        .saveAsTable("workspace.retail_silver.orders_quarantine"))

    target = DeltaTable.forName(batch_df.sparkSession, "workspace.retail_silver.orders")
    (target.alias("t")
        .merge(latest(typed.filter(valid), "order_id").alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
        .whenNotMatchedInsertAll()
        .execute())

def scd2_customers(batch_df, batch_id):
    session = batch_df.sparkSession
    table = "workspace.retail_silver.customers"
    typed = batch_df.selectExpr(
        "try_cast(customer_id AS BIGINT) AS customer_id", "name", "city", "email",
        "try_cast(updated_at AS TIMESTAMP) AS updated_at"
    ).filter("customer_id IS NOT NULL AND updated_at IS NOT NULL")

    src = latest(typed, "customer_id").withColumn("row_hash", F.sha2(F.concat_ws(
        "||", *[F.coalesce(F.col(c), F.lit("")) for c in ["name", "city", "email"]]), 256))

    current = session.table(table).filter("is_current")
    changed = (src.alias("s").join(current.alias("c"), "customer_id")
        .filter("s.row_hash <> c.row_hash AND s.updated_at > c.effective_from")
        .select("s.*"))

    # A NULL merge_key never matches, so changed customers also get a new row
    staged = (changed.withColumn("merge_key", F.lit(None).cast("bigint"))
        .unionByName(src.withColumn("merge_key", F.col("customer_id"))))

    (DeltaTable.forName(session, table).alias("t")
        .merge(staged.alias("s"), "t.customer_id = s.merge_key AND t.is_current")
        .whenMatchedUpdate(
            condition="t.row_hash <> s.row_hash AND s.updated_at > t.effective_from",
            set={"is_current": "false", "effective_to": "s.updated_at"})
        .whenNotMatchedInsert(values={
            "customer_id": "s.customer_id", "name": "s.name", "city": "s.city",
            "email": "s.email", "row_hash": "s.row_hash",
            "effective_from": "s.updated_at",
            "effective_to": "CAST(NULL AS TIMESTAMP)", "is_current": "true"})
        .execute())

for entity, fn in [("orders", upsert_orders), ("customers", scd2_customers)]:
    (spark.readStream.table(f"workspace.retail_bronze.{entity}")
        .writeStream.foreachBatch(fn)
        .option("checkpointLocation", f"{CHECKPOINTS}/silver_{entity}")
        .trigger(availableNow=True)
        .start()
        .awaitTermination())

# Products are a small reference table: full overwrite is enough
(spark.table("workspace.retail_bronze.products").selectExpr(
    "try_cast(product_id AS BIGINT) AS product_id", "product_name", "category",
    "try_cast(unit_price AS DECIMAL(10,2)) AS unit_price")
    .dropDuplicates(["product_id"])
    .write.mode("overwrite").saveAsTable("workspace.retail_silver.products"))

# COMMAND ----------

for t in ["orders", "customers", "products", "orders_quarantine"]:
    print(t, spark.table(f"workspace.retail_silver.{t}").count())