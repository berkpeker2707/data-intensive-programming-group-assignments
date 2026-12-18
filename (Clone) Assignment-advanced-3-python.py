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
from pyspark.sql.window import Window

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
targetPath: str = f"{studentStoragePath}/group_Bb_advaced_task3_transactions"

# this will remove all the files from the target path, i.e., a fresh start
cleanTargetFolder(targetPath)

# COMMAND ----------

# Understand actual structure of the dataset

# The path for the datasets
transactionsPath: str = "wasbs://shared@tunics320f2026gen2.blob.core.windows.net/assignment/transactions"

parquetPath:str = f"{transactionsPath}/parquet"
orcPath:str = f"{transactionsPath}/orc"
csvPath:str = f"{transactionsPath}/csv"
jsonPath:str = f"{transactionsPath}/json"

# Gather all subdirectories
parquetParts: list[str] = getDirectoryList(parquetPath)
orcParts: list[str] = getDirectoryList(orcPath)
csvParts: list[str] = getDirectoryList(csvPath)
jsonParts: list[str] = getDirectoryList(jsonPath)

# print ("parqutes:")
# # Inspect the schemas for parquet files
# for path in parquetParts:
#     spark.read.parquet(path).printSchema()

# print("orcs:")
# # Inspect the schemas for orc files
# for path in orcParts:
#     spark.read.orc(path).printSchema()

# print("csvs:")
# # Inspect the schemas for csv files
# for path in csvParts:
#     spark.read.option("header", True).csv(path).printSchema()

# print("jsons")
# # Inspect the schemas for json files
# for path in jsonParts:
#     spark.read.json(path).printSchema()

# Define parquet dataframe 
parquetDF: list[DataFrame] = [ 
    spark.read.parquet(path)
    for path in parquetParts]

# Define roc DataFrame
orcDF: list[DataFrame] = [
    spark.read.orc(path)
    for path in orcParts]

# Define csv DataFrame
csvDF: list[DataFrame] = [
    spark.read.option("header", True).csv(path)
    for path in csvParts]

# Define explicit schema for json to avoid for schema inference (based on the schema inspection of json files and the example output)
jsonSchema: str = """
    transaction_id LONG,
    client_id LONG,
    date STRING,
    time STRING,
    amount_dollars DOUBLE,
    merchant STRING,
    merchant_city STRING,
    merchant_state STRING,
    merchant_country STRING
    """ 
# Define json DataFrame
jsonDF: list[DataFrame] = [
    spark.read.schema(jsonSchema).json(path)
    for path in jsonParts]

# comibne all DFs by column name and fill missing columns with null
allDF: list[DataFrame] = parquetDF + orcDF + csvDF + jsonDF
combinedDF:  DataFrame = allDF[0]
for df in allDF[1:]:
    combinedDF=combinedDF.unionByName(df, allowMissingColumns = True)

combinedDF.write.format("delta").mode("overwrite").save(targetPath)
# combinedDF.printSchema()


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

# load the combined DataFrame as a DeltaTable
deltaTable: DeltaTable = DeltaTable.forPath(spark, targetPath)

# inspect metadata file
metadataPath:str = f"{transactionsPath}/metadata"
statesDF: DataFrame = spark.read.option("header", True).csv(metadataPath)
# statesDF.printSchema()

# Avoid updating transactions which contain all required info by early-filtering 
updatedDF: DataFrame = deltaTable.toDF().filter(F.col("timestamp").isNull() | 
                                               F.col("merchant_id").isNull() |
                                               F.col("merchant_country").isNull() |
                                               F.col("merchant_state").isNull() | 
                                               F.col("amount_dollars").isNull())

# update timestamp for those without timestamp (NULL)
updatedDF = updatedDF.withColumn("timestamp", F.when(F.col("timestamp").isNull(),
                                                     F.to_timestamp(F.concat_ws(" ", F.col("date"), F.col("time")), "dd.MM.yyyy HH:mm")
                                                     ).otherwise(F.col("timestamp")))

# update merchant_id for those with merchant strings 
updatedDF = updatedDF.withColumn("merchant_id", F.when(F.col("merchant_id").isNull(),
                                                     F.regexp_extract(F.col("merchant"), r"merchant: (\d+)", 1).cast("int"))
                                                     .otherwise(F.col("merchant_id")))

# update transaction amounts
updatedDF = updatedDF.withColumn("amount_dollars", F.when(F.col("amount_dollars").isNull(),
                                                   F.regexp_replace(F.col("amount"), r"\$| USD", "").cast("double")).otherwise(F.col("amount_dollars")))                                                                                                                                                         

#join transaction and metadata using broadcast for optimization
updatedDF = updatedDF.join(F.broadcast(statesDF),
                           (updatedDF["merchant_state"] == statesDF["abbreviation"]) & 
                           updatedDF["merchant_country"].isNull(), "left")

# update merchant country
updatedDF = updatedDF.withColumn("merchant_country", F.when(F.col("merchant_country").isNull(), 
                                                            F.when(F.col("state").isNotNull(),"United States").otherwise(F.col("merchant_state"))).otherwise(F.col("merchant_country")))

# update merchant state
updatedDF = updatedDF.withColumn("merchant_state", F.when(F.col("merchant_country") == "United States", 
                                                            F.when(F.col("state").isNotNull(),
                                                                   F.col("state")).otherwise(F.col("merchant_state"))).otherwise(""))

# select only colums required for merging
updatedDF = updatedDF.select("transaction_id", "timestamp", "merchant_id", "amount_dollars", "merchant_state", "merchant_country")

# merge modified data into the delta table
deltaTable.alias("target").merge(updatedDF.alias("source"),
                                 "target.transaction_id = source.transaction_id"
                                 ).whenMatchedUpdate(
                                     set={
                                         "timestamp" : "source.timestamp",
                                         "merchant_id" : "source.merchant_id",
                                         "amount_dollars" : "source.amount_dollars",
                                         "merchant_state" : "source.merchant_state",
                                         "merchant_country" : "source.merchant_country"
                                     }
                                 ).execute()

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

# select only the required columns for phase 3
transactionsDF: DataFrame = deltaTable.toDF().select("merchant_id", "timestamp", "amount_dollars", "merchant_state", "merchant_country")

usMerchantStats: DataFrame = transactionsDF.filter(F.col("merchant_country") == "United States"
                                                 ).groupBy("merchant_id", "merchant_state").agg(
                                                     F.count("*").alias("transactions"),
                                                     F.sum("amount_dollars").alias("stateTotal")
                                                 )

# Each row represents a unique state for merchant, so count is sufficient
# cache top 10 US merchants because they are reused later
usMerchantsDF: DataFrame = usMerchantStats.groupBy("merchant_id").agg(F.sum("transactions").alias("num_transactions"),
                                                                      F.count("*").alias("num_states"),
                                                                      F.max_by(F.col("merchant_state"), F.col("stateTotal")).alias("best_state"),
                                                                      F.sum("stateTotal").alias("total_dollars")
                                                                      ).orderBy(F.desc("total_dollars")
                                                                                ).limit(10).withColumn("total_dollars", F.round("total_dollars",2)).cache()

# Filter non-US transactions before calculating merchant-country totals 
nonUsMerchantStats: DataFrame = transactionsDF.filter(F.col("merchant_country") != "United States"
                                                 ).groupBy("merchant_id", "merchant_country").agg(
                                                     F.count("*").alias("transactions"),
                                                     F.sum("amount_dollars").alias("countryTotal")
                                                 )
# Calculate merchant statistics and identify the country with highest dollar total
nonUSMerchantsDF: DataFrame = nonUsMerchantStats.groupBy("merchant_id").agg(F.sum("transactions").alias("num_transactions"),
                                                                      F.count("*").alias("num_countries"),
                                                                      F.max_by(F.col("merchant_country"), F.col("countryTotal")).alias("best_country"),
                                                                      F.sum("countryTotal").alias("total_dollars")
                                                                      ).orderBy(F.desc("total_dollars")
                                                                                ).limit(10).withColumn("total_dollars", F.round("total_dollars",2))
# Exclude all transactions of the top 10 merchants in US using a left anti join
# Broadcast only their IDs to avoid shuffling the large transaction DataFrame
remainingDF : DataFrame = transactionsDF.join(F.broadcast(usMerchantsDF.select("merchant_id")), 
                                             "merchant_id", "left_anti").withColumn("area", F.when(
                                                 F.col("merchant_country") == "United States", F.col("merchant_state")
                                             ).otherwise("World")).select("merchant_id", "timestamp", "amount_dollars", "area")


# reuse same aggregation and ranking logic for annual and December treansactions
def getTopAreas(df: DataFrame) -> DataFrame:

    # Calculate total dollar amount per merchants in each area
    areaMerchantStatDF: DataFrame = df.groupBy("area", "merchant_id").agg(F.sum("amount_dollars").alias("total_dollars"))
    
    # Rank merchants indpendently in each area
    merchantWindow = Window.partitionBy("area").orderBy(F.desc("total_dollars"))

    # Keep top 3 merchants before aggregation
    top3AreaMechant: DataFrame = areaMerchantStatDF.withColumn("position", F.row_number().over(merchantWindow)).filter(F.col("position") <= 3)

    # Calculate total dollar amount for the top 3 merchants and their totals in one row per area
    areaStatDF: DataFrame = top3AreaMechant.groupBy("area").agg(F.sum("total_dollars").alias("area_total"),
                                                            F.max(F.when(F.col("position") == 1, F.col("merchant_id"))).alias("merchant_1"),
                                                            F.max(F.when(F.col("position") == 1, F.col("total_dollars"))).alias("total_1"),
                                                            F.max(F.when(F.col("position") == 2, F.col("merchant_id"))).alias("merchant_2"),
                                                            F.max(F.when(F.col("position") == 2, F.col("total_dollars"))).alias("total_2"),
                                                            F.max(F.when(F.col("position") == 3, F.col("merchant_id"))).alias("merchant_3"),
                                                            F.max(F.when(F.col("position") == 3, F.col("total_dollars"))).alias("total_3"))
    
    # Rank US states and world seperately so world is always included in addition to 8 highest Us states
    areaWindow = Window.partitionBy(F.col("area")=="World").orderBy(F.desc("area_total"))

    # Keep top 8 US states and world before final sorting                                                        
    return areaStatDF.withColumn("areaPosition", F.row_number().over(areaWindow)).filter(F.col("areaPosition") <= 8).orderBy(F.desc("area_total")).select("area", "merchant_1", F.round("total_1", 2).alias("total_1"), "merchant_2", F.round("total_2", 2).alias("total_2"),"merchant_3", F.round("total_3", 2).alias("total_3"))
                                                      
# Calculate annual results using all remaining transactions
areaDF: DataFrame = getTopAreas(remainingDF)

# Filter December transactions before aggregation and ranking
# befor cheking the moodle, I used the folowing which gave different results than exampl output:
# areaDecemberDF: DataFrame = getTopAreas(remainingDF.filter(F.month("timestamp") == 12))
# after checking moodle I changed it to the following:
areaDecemberDF: DataFrame = getTopAreas(remainingDF.filter((F.year("timestamp") == 2015) & (F.month("timestamp") == 12)))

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
# MAGIC
# MAGIC This task is done and optimized by only me (Farnaz Delirie)
# MAGIC
# MAGIC In task 2, I used AI to find a way to exctract the numeric part from the whole string and learn about regexp, also to understand the way how regexp_extract and regexp_replace work
# MAGIC I also used it to find whenMatchedUpdate and left_anti and how they are utilized.
# MAGIC For task 3 I used it for debugging and writting a few more tests to check my results correctness for last task of phase 3. Then I cheked the moodle Q&A area and I understood the problem was with the task text