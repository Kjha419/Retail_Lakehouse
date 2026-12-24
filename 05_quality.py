# Databricks notebook source
def count(sql):
    return spark.sql(sql).count()

checks = {
    "duplicate orders": count("""SELECT order_id FROM workspace.retail_silver.orders
        GROUP BY order_id HAVING count(*) > 1"""),
    "two current rows for a customer": count("""SELECT customer_id
        FROM workspace.retail_silver.customers WHERE is_current
        GROUP BY customer_id HAVING count(*) > 1"""),
    "orders without a customer": count(
        "SELECT 1 FROM workspace.retail_gold.fact_sales WHERE customer_sk IS NULL"),
    "fact and silver row gap": abs(
        spark.table("workspace.retail_gold.fact_sales").count()
        - spark.table("workspace.retail_silver.orders").count()),
}

failed = {name: n for name, n in checks.items() if n > 0}
assert not failed, f"Data quality failed: {failed}"

# COMMAND ----------

print(checks)