# Databricks notebook source
# MAGIC %md
# MAGIC Copyright 2026 Tampere University<br>
# MAGIC This notebook and software was developed for a Tampere University course COMP.CS.320.<br>
# MAGIC This source code is licensed under the MIT license. See LICENSE in the exercise repository root directory.<br>
# MAGIC Author(s): Ville Heikkilä \([ville.heikkila@tuni.fi](mailto:ville.heikkila@tuni.fi))

# COMMAND ----------

# MAGIC %md
# MAGIC # COMP.CS.320 - Group assignment - Advanced task 3
# MAGIC
# MAGIC This is the **Python** version of the optional advanced task 3.<br>
# MAGIC Switch to the Scala version, if you want to do the assignment in Scala.
# MAGIC
# MAGIC Add your solutions to the cells following the task instructions. You are free to add more cells if you feel it is necessary.<br>
# MAGIC The example outputs are given in a separate notebook in the same folder as this one.
# MAGIC
# MAGIC Look at the notebook for the basic tasks for general information about the group assignment.
# MAGIC
# MAGIC Don't forget to **submit your solutions to Moodle**, [Group assignment submission](https://moodle.tuni.fi/mod/assign/view.php?id=4162920), once your group is finished with the assignment.<br>
# MAGIC Moodle allows multiple submissions, so you can update your work after the initial submission until the deadline.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Short summary on assignment points
# MAGIC
# MAGIC ##### Minimum requirements (points: 0-20 out of maximum of 60):
# MAGIC
# MAGIC - All basic tasks implemented (at least in "a close enough" manner)
# MAGIC - Moodle submission for the group
# MAGIC
# MAGIC ##### For those aiming for higher points (0-60):
# MAGIC
# MAGIC - All basic tasks implemented
# MAGIC - Correct and optimized solutions for the basic tasks (advanced task 1) (0-20 points)
# MAGIC - Two of the other three advanced tasks (2-4) implemented
# MAGIC     - Each graded advanced task will give 0-20 points
# MAGIC     - This notebook is for **advanced task 3**
# MAGIC - Moodle submission for the group

# COMMAND ----------

# Add any required imports here
from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

studentStoragePath: str = "wasbs://students@tunics320f2026gen2.blob.core.windows.net"

# COMMAND ----------

# returns a list of existing subdirectories under the input path
def getDirectoryList(path: str) -> list[str]:
    return sorted([
        file_info.path
        for file_info in dbutils.fs.ls(path)
        if file_info.isDir
    ])

# remove all files and folders from the target path
def cleanTargetFolder(path: str) -> None:
    try:
        for file_info in dbutils.fs.ls(path):
            if file_info.isDir():
                cleanTargetFolder(file_info.path)
            try:
                dbutils.fs.rm(path, recurse=True)
            except:
                pass
    except:
        pass

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 3 - Phase 1 - Loading the data
# MAGIC
# MAGIC The folder `assignment/transactions` in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2026-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2026gen2/path/shared/etag/%220x8DE33DC133306E1%22/defaultId//publicAccessVal/None) contains financial dataset with transaction records. The data is based on [https://www.kaggle.com/datasets/computingvictor/transactions-fraud-datasets](https://www.kaggle.com/datasets/computingvictor/transactions-fraud-datasets) dataset which is made available under Apache License, Version 2.0, [https://www.apache.org/licenses/LICENSE-2.0](https://www.apache.org/licenses/LICENSE-2.0). Only a limited part of the transaction data is included in this task.
# MAGIC
# MAGIC The dataset is divided into 24 parts, which have different file formats and can have slightly differing schemas.
# MAGIC
# MAGIC - The data in `Parquet` format is in the subdirectory `assignment/transactions/parquet`
# MAGIC - The data in `Apache ORC` format is in the subdirectory `assignment/transactions/orc`
# MAGIC - The data in `CSV` format is in the subdirectory `assignment/transactions/csv`
# MAGIC - The data in `JSON` format is in the subdirectory `assignment/transactions/json`
# MAGIC
# MAGIC You are given a helper function, `getDirectoryList`, that can be used to get the paths of the subdirectories under the input path.
# MAGIC
# MAGIC #### The task for phase 1
# MAGIC
# MAGIC - Load the data from all given parts and combine them together using the Delta Lake format. \
# MAGIC   The goal is to write the combined data in Delta format to the [Students container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2026-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2026gen2/path/students/etag/%220x8DE33DC138647DB%22/defaultId//publicAccessVal/None) to folder indicated by `targetPath`.

# COMMAND ----------

# The path for writing the data to the students container to be used in the following tasks
targetPath: str = f"{studentStoragePath}/change-this-path-to-something-unique-for-your-group-and-remove-question-marks" ???

# this will remove all the files from the target path, i.e., a fresh start
cleanTargetFolder(targetPath)

# COMMAND ----------

???

# COMMAND ----------

# test code for phase 1
transaction_ids: list[int] = [
    15471290, 15540933, 15614378, 15684702, 15743561, 15813630, 15887875, 15958050,
    16027329, 16097715, 16173489, 16243958, 16313703, 16384092, 16459459, 16529507,
    16605087, 16675317, 16745233, 16815275, 16890288, 16956577, 17030940, 17101718
]

phase1TestDF: DataFrame = spark.read.format("delta").load(targetPath)
print(f"Total number of transactions: {phase1TestDF.count()}")
print("Example transactions:")
phase1TestDF \
    .filter(F.col("transaction_id").isin(*transaction_ids)) \
    .orderBy(F.col("transaction_id").asc()) \
    .show(24, False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 3 - Phase 2 - Updating the data
# MAGIC
# MAGIC Four features regarding the transaction information are given in different ways in the original data.
# MAGIC
# MAGIC - The timestamps are either given as TimestampType in `timestamp` column, or as StringTypes in separate `date` and `time` columns.
# MAGIC - The merchant ids are either given as IntegerType in `merchant_id` column, or as StringType in `merchant` column in a different format.
# MAGIC - The merchant state/country location is given in two different ways:
# MAGIC     - either as StringTypes in columns `merchant_state` and `merchang_country`
# MAGIC         - for locations outside the United States, the `merchant_state` will be an empty string
# MAGIC     - or as a single StringType in column `merchant_state`
# MAGIC         - for locations in the United States, the column contains a 2-letter code for the state
# MAGIC         - for locations outside the United States, the column contains the name of the country
# MAGIC - The transaction amount is given either as StringType in `amount` column, or as DoubleType in `amount_dollars` column.
# MAGIC     - The string in the `amount` column is either in format `$64.63` or in format `64.63 USD`. Negative numbers are possible, e.g., `$-12.34` or `-12.34 USD`.
# MAGIC
# MAGIC The folder `assignment/transactions/metadata/` in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2026-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2026gen2/path/shared/etag/%220x8DE33DC133306E1%22/defaultId//publicAccessVal/None) contains a CSV file with the information on the US state names and their 2-letter abbreviations.
# MAGIC
# MAGIC #### The task for phase 2
# MAGIC
# MAGIC Modify and update the combined data written in phase 1 with the following:
# MAGIC
# MAGIC - For rows which have the timestamp given with two columns, `date` and `time`, \
# MAGIC   update the `timestamp` column value with the corresponding timestamp value.
# MAGIC - For rows which have the merchant id given as a string in column `merchant`, \
# MAGIC   update the `merchant_id` column value with the corresponding integer value.
# MAGIC - For rows which have the merchant state/country location given in single column, `merchant_state`
# MAGIC     - update the `merchant_country` column with the corresponding country string
# MAGIC     - and update the `merchant_state` column with the full state name for US locations, and with an empty string for non-US locations
# MAGIC - For rows which have the transaction amount given as a string, update the `amount_dollars` column value with the corresponding double value.
# MAGIC
# MAGIC You should utilize the Delta Lake properties (using DeltaTable object) that allow you to add updates that modify existing rows by merging the modified data. \
# MAGIC To get full points from the task, you should not just overwrite the entire data from phase 1 with the modified version.
# MAGIC
# MAGIC The final goal is to have an updated dataset written in Delta format in the target location at the student container.<br>
# MAGIC And all the following columns should have non-null values:
# MAGIC
# MAGIC - `transaction_id`
# MAGIC - `timestamp`
# MAGIC - `client_id`
# MAGIC - `amount_dollars`
# MAGIC - `merchant_id`
# MAGIC - `merchant_city`
# MAGIC - `merchant_state`
# MAGIC - `merchant_country`

# COMMAND ----------

???

# COMMAND ----------

# test code for phase 2
phase2TestTable: DeltaTable = DeltaTable.forPath(spark, targetPath)

print(f"Total number of transactions: {phase2TestTable.toDF().count()}")
print("Example transactions:")
phase2TestTable.toDF() \
    .select("transaction_id", "timestamp", "client_id", "amount_dollars", "merchant_id", "merchant_city", "merchant_state", "merchant_country") \
    .filter(F.col("transaction_id").isin(*transaction_ids)) \
    .orderBy(F.col("transaction_id").asc()) \
    .show(24, truncate=False)

# COMMAND ----------

# further test code for phase 2 to show the current data history
import time
time.sleep(15)  # wait a bit to allow possible automatic optimizations to happen
print("History for the Delta Lake at target location:")
phase2TestTable.history() \
    .select(
        F.col("version"),
        F.col("operation"),
        F.col("operationParameters.mode"),
        F.coalesce(F.col("operationParameters.auto"), F.lit(False)).alias("auto"),
        F.coalesce(F.col("operationMetrics.numFiles"), F.col("operationMetrics.numAddedFiles"), F.col("operationMetrics.numTargetFilesAdded")).alias("addedFiles"),
        F.coalesce(F.col("operationMetrics.numRemovedFiles"), F.col("operationMetrics.numTargetFilesRemoved")).alias("removedFiles"),
        F.col("operationMetrics.numOutputRows").alias("rows"),
        F.col("operationMetrics.numTargetRowsUpdated").alias("rowsUpdated"),
        F.col("timestamp")
    ) \
    .show(100, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 3 - Phase 3 - Data calculations
# MAGIC
# MAGIC The transaction data is mostly US-based, but contains some transactions from other parts of the world.<br>
# MAGIC For this task, the top merchant is the one who had the highest total transactions in dollars.
# MAGIC
# MAGIC #### The task for phase 3
# MAGIC
# MAGIC Using the updated data from phase 2
# MAGIC
# MAGIC - Find the top 10 merchants selling in the United States with the following information:
# MAGIC     - number of total transactions
# MAGIC     - the number of US states the merchant has made transactions
# MAGIC     - the US state the merchant had the highest dollar total with the transactions
# MAGIC     - the total dollar amount for all transactions
# MAGIC - Find the top 10 merchants selling outside the United States with the following information:
# MAGIC     - number of total transactions
# MAGIC     - the number of countries the merchant has made transactions
# MAGIC     - the country the merchant had the highest dollar total with the transactions
# MAGIC     - the total dollar amount for all transactions
# MAGIC - Ignoring any transactions by the top 10 merchants selling in the United States (1st question) and \
# MAGIC   considering each US state separately as areas and all transactions outside the United States as one area, `World`, \
# MAGIC   find the top 3 merchants in each area:
# MAGIC     - In the result include the area name, merchants names, and the total transactions for each merchant in the area.
# MAGIC     - In the final result include the 8 areas where the combined transactions of the top 3 merchants are highest as well as the `World` area.
# MAGIC - Finally, repeat the previous step (finding top 3 merchants in each area) but only consider transactions during December.

# COMMAND ----------

usMerchantsDF: DataFrame = ???

nonUSMerchantsDF: DataFrame = ???

areaDF: DataFrame = ???

areaDecemberDF: DataFrame = ???

# COMMAND ----------

print("Top 10 merchants selling in the US:")
usMerchantsDF.show(truncate=False)

# COMMAND ----------

print("Top 10 merchants selling outside the US:")
nonUSMerchantsDF.show(truncate=False)

# COMMAND ----------

print("The top 3 merchants for each area (excluding top 10 US merchants):")
areaDF.show(truncate=False)

# COMMAND ----------

print("The top 3 merchants in December transactions for each area (excluding top 10 US merchants):")
areaDecemberDF.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## General information
# MAGIC
# MAGIC Add any group work and AI related information about the Advanced task 3 to the Basic tasks notebook (Basic Task 10, General information).