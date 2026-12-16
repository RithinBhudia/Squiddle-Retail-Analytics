# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

valut_url = "https://squiddle-keyvault.vault.azure.net/"

client_id = notebookutils.credentials.getSecret(valut_url, "ebay-client-id")

client_secret = notebookutils.credentials.getSecret(valut_url, "ebay-client-secret")

print("Credentials retrieved successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
