# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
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
            "q": "cycling bib shorts",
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

# CELL ********************

ebay_df.count()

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
