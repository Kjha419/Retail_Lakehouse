# Databricks notebook source
from pyspark.sql import functions as F

def save(df, name):
    df.write.mode("overwrite").saveAsTable(f"workspace.retail_gold.{name}")

dim_customer = (spark.table("workspace.retail_silver.customers")
    .withColumn("customer_sk",
        F.sha2(F.concat_ws("|", "customer_id", "effective_from"), 256))
    .drop("row_hash"))
save(dim_customer, "dim_customer")
save(spark.table("workspace.retail_silver.products"), "dim_product")

o = spark.table("workspace.retail_silver.orders").alias("o")
c = spark.table("workspace.retail_gold.dim_customer").alias("c")
p = spark.table("workspace.retail_gold.dim_product").alias("p")

fact = (o.join(c,
          (F.col("o.customer_id") == F.col("c.customer_id"))
          & (F.col("o.order_ts") >= F.col("c.effective_from"))
          & (F.col("c.effective_to").isNull()
             | (F.col("o.order_ts") < F.col("c.effective_to"))), "left")
    .join(F.broadcast(p), F.col("o.product_id") == F.col("p.product_id"), "left")
    .select("o.order_id", "c.customer_sk", "o.product_id",
            F.to_date("o.order_ts").alias("order_date"), "o.status", "o.quantity",
            (F.col("o.quantity") * F.col("p.unit_price")).alias("amount")))
save(fact, "fact_sales")

daily = (spark.table("workspace.retail_gold.fact_sales")
    .join(spark.table("workspace.retail_gold.dim_customer"), "customer_sk")
    .join(spark.table("workspace.retail_gold.dim_product"), "product_id")
    .groupBy("order_date", "city", "category")
    .agg(F.sum("amount").alias("revenue"), F.count("order_id").alias("orders")))
save(daily, "daily_sales")

# COMMAND ----------

print(spark.table("workspace.retail_gold.fact_sales").count())
display(spark.table("workspace.retail_gold.daily_sales").limit(10))

# COMMAND ----------

display(spark.sql("""
SELECT customer_id, city, effective_from, effective_to, is_current
FROM workspace.retail_gold.dim_customer
WHERE customer_id IN (SELECT customer_id FROM workspace.retail_gold.dim_customer
                      GROUP BY customer_id HAVING count(*) > 1)
ORDER BY customer_id, effective_from
"""))