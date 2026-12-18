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

import requests

valut_url = "https://squiddle-keyvault.vault.azure.net/"

client_id = notebookutils.credentials.getSecret(valut_url, "ebay-client-id")

client_secret = notebookutils.credentials.getSecret(valut_url, "ebay-client-secret")

token_endpoint = "https://api.ebay.com/identity/v1/oauth2/token"

r = requests.post(token_endpoint, auth=(client_id, client_secret),data = {
    "grant_type" : "client_credentials",
    "scope": "https://api.ebay.com/oauth/api_scope"
}, timeout = 30)

r.raise_for_status()

response_data = r.json()
access_token = r.json()["access_token"]

print("authentication successful")



def extract_listings(query):


    search_endpoint = "https://api.ebay.com/buy/browse/v1/item_summary/search"

    # what were searching for
    params = {
        "q": query,
        "limit": 200,
        "offset": 0
    }

    # how request should be handeled
    headers = {
        "Authorization": f"Bearer {access_token}",
        "X-EBAY-C-MARKETPLACE-ID": "EBAY_GB"
    }


    search_r = requests.get(
        search_endpoint,
        headers = headers,
        params = params,
        timeout = 30
    )

    search_r.raise_for_status()

    listing_data = search_r.json()

    for n in [200, 400, 600]:
        # what were searching for
        params = {
            "q": query,
            "limit": 200,
            "offset": n
        }

        # how request should be handeled
        headers = {
            "Authorization": f"Bearer {access_token}",
            "X-EBAY-C-MARKETPLACE-ID": "EBAY_GB"
        }

        search_r_temp = requests.get(
            search_endpoint,
            headers = headers,
            params = params,
            timeout = 30
        )
        search_r_temp.raise_for_status()

        listing_data["itemSummaries"].extend(search_r_temp.json().get("itemSummaries", []))

    return listing_data


print("data extraction successful")

bib_shorts = extract_listings("mens cycling bib shorts")

womens_tights = extract_listings("womens cycling tights")

mens_sports_shorts = extract_listings("mens cycling sports shorts")




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

items = bib_shorts["itemSummaries"]

unique_ids = set(item["itemId"] for item in items)

print("Total listings:", len(items))
print("Unique listings:", len(unique_ids))
print("Duplicates:", len(items) - len(unique_ids))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
from pyspark.sql.functions import col, lit

def transform_listings(data, category):

    items = data["itemSummaries"]

    json_dump  = [json.dumps(item) for item in items]

    df = spark.read.json(
        spark.sparkContext.parallelize(json_dump)
    )

    df_cleaned = df.select(
        col("itemId").alias("item_id"),
        col("title"),
        col("price.value").cast("decimal(12,2)").alias("price"),
        col("price.currency").alias("currency"),
        col("condition"),
        col("itemWebUrl").alias("listing_url"),
        lit(category).alias("search_category")
    )

    return df_cleaned

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_bib_shorts = transform_listings(bib_shorts,  "Mens Bib Shorts")

df_womens_tights = transform_listings(womens_tights,"Womens Tights")

df_sports_shorts = transform_listings(mens_sports_shorts,"Mens Sports Shorts")


# combine the data
ebay_df = df_bib_shorts.unionByName(
    df_womens_tights.unionByName(
        df_sports_shorts
    )
)
display(ebay_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Data Quality Validation

# CELL ********************

# total number of records
print(ebay_df.count())

# check records per category
ebay_df.groupBy("search_category").count().show()

# check all items are in GBP
ebay_df.groupBy("currency").count().show()

# check for duplicate listings (ID)
ebay_df.groupBy("item_id").count().filter("count > 1").show()
# number of duplicate item IDs
print("duplicate ID's:",ebay_df.count() - ebay_df.select("item_id").distinct().count())
print("duplicate ID, search_category pairs:",ebay_df.count() - ebay_df.select(["item_id", "search_category"]).distinct().count())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import countDistinct, col

# do the duplicate id products have the same prices?
ebay_df.groupBy("item_id").agg(
    countDistinct("price").alias("distinct_price")
).filter(
    col("distinct_price")> 1
).show()

# inspect the one item
ebay_df.filter(
    col("item_id") == "v1|267863670197|0"
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Duplicate price consistency check: Only one listed ID was found to have multiple listing with different prices. These prices are very similar and as the products are listed as used, it will be excluded from the new product competitor benchmark. This prevents the price inconsistancy from affecting the final analysis.

# CELL ********************

# how many items are prices 0 or under
print(ebay_df.filter(col("price") <= 0).count())

# price distributions
ebay_df.select("price").describe().show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# exploring conditions
ebay_df.groupBy("condition").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# new with box is unusual packaging for clothing, investigate

ebay_df.filter(
    col("condition") == "New with box"
).select("title", "search_category").show(truncate=False)
# conclusion: its a little off to have a box packaging, but nothing unusual other than that.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Product condition validation:** Most listings are either new with tags (1,142) or used (1,060). Only new products, with or without tags, will be included to ensure a fair price comparison with Squiddle.

# MARKDOWN ********************

# ## Data Cleaning

# CELL ********************

from pyspark.sql.functions import col, lower, trim

# copy dataframe to clean
ebay_cleaned = ebay_df

# remove duplicates for item_id and search_category pairs
ebay_cleaned = ebay_cleaned.dropDuplicates(
    ["item_id", "search_category"]
)

# before and after reccord counts
print("Before:", ebay_df.count())
print("After:", ebay_cleaned.count())

ebay_cleaned = ebay_cleaned.withColumn(
    "title_cleaned",
    lower(trim(col("title")))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import when


ebay_cleaned = ebay_cleaned.withColumn(
    "condition_cleaned",
    lower(trim(col("condition")))
)

# add column for when the items have the relevent words in them.
ebay_cleaned = ebay_cleaned.withColumn(
    "is_relevant",
    when(
        col("search_category") == "Mens Bib Shorts",
        col("title_cleaned").contains("bib") & col("title_cleaned").contains("shorts")
        ).when(
            col("search_category") == "Womens Tights",
            col("title_cleaned").contains("tights")
        ).when(
            col("search_category") == "Mens Sports Shorts",
            col("title_cleaned").contains("shorts") & ~col("title_cleaned").contains("bib")
        ).otherwise(False)
        )



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# show how many are relevant/ not relevant from each search category.
ebay_cleaned.groupBy("search_category").pivot("is_relevant").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

ebay_cleaned = ebay_cleaned.withColumn(
    "is_comparable",
    when(
        col("is_relevant") &
        col("condition_cleaned").isin(
            "new",
            "new with tags",
            "new without tags"
        ) &
        (col("price") > 0) &
        (col("currency") == "GBP"),
        True
    ).otherwise(False)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# is_comparable split by search_category
ebay_cleaned.groupBy("search_category").pivot("is_comparable").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# check -- should be 0.
ebay_cleaned.filter(
    col("is_comparable") & ~col("is_relevant")
).count()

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

# dataframe for only comparable ebay items
ebay_comparable = ebay_cleaned.filter(
    col("is_comparable") == True
)

# how many of the extracted items made it to comparable
ebay_comparable.groupby("search_category").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import median, min, max, count

ebay_benchmark = ebay_comparable.groupBy(
    "search_category"
).agg(
    count("*").alias("listing_count"),
    median("price").alias("median_price"),
    min("price").alias("min_price"),
    max("price").alias("max_price")
)

ebay_benchmark.show()


# save the benchmark results to the gold schema for pretty dashboarding.
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")
ebay_benchmark.write.format("delta").mode("overwrite").saveAsTable("gold.ebay_benchmark")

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
