# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "137e9ddd-3ecb-48c9-b448-a543de46bcbc",
# META       "default_lakehouse_name": "squiddle_lakehouse",
# META       "default_lakehouse_workspace_id": "001fa1d1-a105-4ee8-89e0-91dcc154c649",
# META       "known_lakehouses": [
# META         {
# META           "id": "137e9ddd-3ecb-48c9-b448-a543de46bcbc"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

sales_df = spark.read.csv(
    "Files/bronze/squiddle_sales.csv",
    header=True,
    inferSchema=True
)

display(sales_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

sales_df.printSchema()

print(sales_df.count())

sales_df.describe().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, when

# missing values
sales_df.select([
    count(when(col(c).isNull(), 1)).alias(c)
    for c in sales_df.columns
]).show()

# check prices are valid
print(sales_df.filter(col("ProductPrice") <= 0).count())
print(sales_df.filter(col("ProductCost") < 0).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# inspecting
sales_df.filter(
    col("ModelName") == "Men's Bib-Shorts"
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# for row inspection -- notice long decimals in quantitiy -- investigate this
#sales_df.select("ModelName").distinct().show(100, truncate=False)

from pyspark.sql.functions import col, abs, round
import pyspark.sql.functions as F

# how many 
fractional_sales = sales_df.filter(
    abs(col("Quantity") - round(col("Quantity"))) > 0.001
)

fractional_sales.groupBy("ModelName").count().show()

### What percentage of items are affected?

# consider only rows with items we care about
target_sales = sales_df.filter(
    col("ModelName").isin(
        "Men's Bib-Shorts",
        "Women's Tights",
        "Men's Sports Shorts"
    )
)

target_sales = target_sales.withColumn(
    "is_fractional",
    abs(col("Quantity") - round(col("Quantity"))) > 0.001
)

target_sales.groupby("ModelName").agg(
    F.count("*").alias("total_records"),
    F.sum(F.when(F.col("is_fractional") == True, 1).otherwise(0)).alias("fractional_count"),
    (100*(( F.sum(F.when(F.col("is_fractional") == True, 1).otherwise(0))) /(F.count("*"))
    )).alias("percentage_fractional")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

target_sales.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

## how much profit comes from the fractional quantities

# add profit column:
target_sales = target_sales.withColumn(
    "profit",
    (F.col("ProductPrice") - F.col("ProductCost")) *
    F.col("Quantity")
)

import pyspark.sql.functions as F

target_sales.groupBy("ModelName").agg(
    F.sum("profit").alias("total_profit"),
    F.sum(
        F.when(F.col("is_fractional"), F.col("profit"))
        .otherwise(0)
    ).alias("fractional_record_profit")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# schemas if they do not exist
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

# ave validated sales data to silver
sales_df.write.format("delta").mode("overwrite").saveAsTable("silver.sales_cleaned")

# save relevant products rows to gold
target_sales.write.format("delta").mode("overwrite").saveAsTable("gold.target_sales")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
