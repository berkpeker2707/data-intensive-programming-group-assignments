# Databricks notebook source
# MAGIC %md
# MAGIC Copyright 2026 Tampere University<br>
# MAGIC This notebook and software was developed for a Tampere University course COMP.CS.320.<br>
# MAGIC This source code is licensed under the MIT license. See LICENSE in the exercise repository root directory.<br>
# MAGIC Author(s): Ville Heikkilä \([ville.heikkila@tuni.fi](mailto:ville.heikkila@tuni.fi))

# COMMAND ----------

# MAGIC %md
# MAGIC # COMP.CS.320 - Group assignment - Basic tasks
# MAGIC
# MAGIC This is the **Python** version of the assignment containing the compulsory basic tasks.<br>
# MAGIC Switch to the Scala version, if you want to do the assignment in Scala.
# MAGIC
# MAGIC In all tasks, add your solutions to the cells following the task instructions. You are free to add more cells if you feel it is necessary.<br>
# MAGIC The example outputs are given in a separate notebook in the same folder as this one: [Assignment-basic-tasks-example-outputs](https://adb-735222077226806.6.azuredatabricks.net/editor/notebooks/675551251031610)
# MAGIC
# MAGIC Don't forget to **submit your solutions to Moodle**, [Group assignment submission](https://moodle.tuni.fi/mod/assign/view.php?id=4162920), once your group is finished with the assignment.<br>
# MAGIC Moodle allows multiple submissions, so you can update your work after the initial submission until the deadline.
# MAGIC
# MAGIC ## Basic tasks (compulsory)
# MAGIC
# MAGIC There are, in total, ten basic tasks that every group must complete in order to have an accepted assignment.
# MAGIC
# MAGIC There are three separate datasets used in the coding tasks.
# MAGIC
# MAGIC - The basic tasks 1-2 deals with video game sales data.
# MAGIC - The basic tasks 3-5 use a dataset about cities around the world.
# MAGIC - The basic tasks 6-9 are done using a dataset containing events from ice hockey matches.
# MAGIC - Finally, the basic task 10 asks some information on your assignment working process.
# MAGIC
# MAGIC ## Advanced tasks (optional)
# MAGIC
# MAGIC There are in total of four advanced tasks that can be done to gain some course points. Despite the name, the advanced tasks may or may not be harder than the basic tasks.
# MAGIC
# MAGIC The advanced task 1 asks you to do all the basic tasks in an optimized way. You might gain some points from this without directly trying, by just implementing the basic tasks efficiently. Logic errors and other issues that cause the basic tasks to give wrong results will be considered in the grading of the first advanced task. A maximum of 20 points will be given based on advanced task 1. Both the basic tasks and the advanced task 1 are done using this notebook, and submitted to Moodle together.
# MAGIC
# MAGIC The other three advanced tasks, are separate tasks and their implementation does not affect the grade given for the advanced task 1.<br>
# MAGIC Only two of the three available tasks will be graded, and each graded task can provide a maximum of 20 points to the total.<br>
# MAGIC You can attempt all three tasks, but only submit at most two of them to Moodle.<br>
# MAGIC Otherwise, the group assignment grader will randomly pick two of the tasks and ignore the third.
# MAGIC
# MAGIC It is possible to gain partial points from the advanced tasks. I.e., if you have not completed the task fully but have implemented some part of the task, you might gain some appropriate portion of the points from the task. Logic errors, very inefficient solutions, and other issues will be taken into account in the task grading.
# MAGIC
# MAGIC The advanced tasks 2, 3, and 4 have separate notebooks that contain the actual tasks. The notebooks can be found in the same folder as this one. \
# MAGIC These advanced tasks are also submitted to Moodle as separate files.
# MAGIC
# MAGIC ## Assignment grading
# MAGIC
# MAGIC Failing to do the basic tasks, means failing the assignment and thus also failing the course!<br>
# MAGIC "A close enough" solutions might be accepted => even if you fail to do some parts of the basic tasks, **submit your work to Moodle**.
# MAGIC
# MAGIC Accepted assignment submissions will be graded from 0 to 60 points.
# MAGIC
# MAGIC The maximum grade that can be achieved by doing only the basic tasks is 20/60 points (through advanced task 1).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Short summary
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
# MAGIC - Moodle submission for the group

# COMMAND ----------

# Add any required imports here
import math

from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 1 - Video game sales data
# MAGIC
# MAGIC The CSV file `assignment/sales/video_game_sales_2024.csv` in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2026-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2026gen2/path/shared/etag/%220x8DE33DC133306E1%22/defaultId//publicAccessVal/None) contains video game sales data.<br>
# MAGIC The data is based on [https://www.kaggle.com/datasets/asaniczka/video-game-sales-2024](https://www.kaggle.com/datasets/asaniczka/video-game-sales-2024) dataset which is made available under the ODC Attribution License, [https://opendatacommons.org/licenses/by/1-0/index.html](https://opendatacommons.org/licenses/by/1-0/index.html). For the task, the data was resaved with some original columns removed.
# MAGIC
# MAGIC Load the data from the CSV file into a data frame. The column headers and the first few data lines should provide sufficient information about the source dataset. The numbers in the sales columns are given in millions. Note that many of the rows do not include any sales data.
# MAGIC
# MAGIC Using the data, find answers to the following:
# MAGIC
# MAGIC - Which publisher has the highest total sales in video games in North America, considering games released in years 2006-2015?
# MAGIC - Separating games released in different years and considering only this publisher and only games released in years 2006-2015, what are the total sales, in North America and globally, for each year? And how much of those global sales were for PlayStation 3 (PS3) games?
# MAGIC     - I.e., what are the total sales in North America, in total globally, and in total for PS3 games, for video games released by this publisher in year 2006?<br>
# MAGIC       And the same for year 2007? ...
# MAGIC     - If some sales value is empty (i.e., null), it can be considered as 0 sales for that game in that region.

# COMMAND ----------

salesPath = "wasbs://shared@tunics320f2026gen2.blob.core.windows.net/assignment/sales/video_game_sales_2024.csv"

# Explicit schema: no extra pass over the file for schema inference.
# release_date is read as a string and converted with to_date below.
salesSchema = StructType([
    StructField("title", StringType()),
    StructField("console", StringType()),
    StructField("genre", StringType()),
    StructField("publisher", StringType()),
    StructField("developer", StringType()),
    StructField("critic_score", DoubleType()),
    StructField("na_sales", DoubleType()),
    StructField("jp_sales", DoubleType()),
    StructField("pal_sales", DoubleType()),
    StructField("other_sales", DoubleType()),
    StructField("release_date", StringType()),
])

# The file is read only once: keep the needed columns and the games released in 2006-2015,
# treat missing sales as 0. Cached because both Task 1 and Task 2 use it.
salesDF: DataFrame = (
    spark.read
    .schema(salesSchema)
    .option("header", True)
    .option("sep", "|")
    .csv(salesPath)
    .fillna(0.0, ["na_sales", "jp_sales", "pal_sales", "other_sales"])
    .select(
        "publisher",
        "console",
        F.year(F.to_date("release_date")).alias("year"),
        "na_sales",
        # There is no total sales column: global sales = sum of all regions.
        (F.col("na_sales") + F.col("jp_sales") + F.col("pal_sales") + F.col("other_sales")).alias("global_sales"),
    )
    .filter(F.col("year").between(2006, 2015) & F.col("publisher").isNotNull())
    .cache()
)

# The two publishers with the highest North American sales (only 2 rows are collected to the driver).
topPublishers = (
    salesDF
    .groupBy("publisher")
    .agg(F.sum("na_sales").alias("na_total"))
    .orderBy(F.desc("na_total"))
    .limit(2)
    .collect()
)


def publisherYearlySales(publisher: str) -> DataFrame:
    """Yearly North American, global and PS3 sales (in millions) for the given publisher."""
    return (
        salesDF
        .filter(F.col("publisher") == publisher)
        .groupBy("year")
        .agg(
            F.round(F.sum("na_sales"), 2).alias("na_total"),
            F.round(F.sum("global_sales"), 2).alias("global_total"),
            F.round(F.sum(F.when(F.col("console") == "PS3", F.col("global_sales")).otherwise(0.0)), 2).alias("ps3_total"),
        )
        .orderBy("year")
    )


largestNorthAmericanPublisher: str = topPublishers[0]["publisher"]

largestNorthAmericanPublisherSales: DataFrame = publisherYearlySales(largestNorthAmericanPublisher)

# COMMAND ----------

print(f"The publisher with the highest total video game sales in North America is: '{largestNorthAmericanPublisher}'")
print("Sales data for this publisher:")
largestNorthAmericanPublisherSales.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 2 - The second-best publisher
# MAGIC
# MAGIC Using the video game sales data from task 1, find the similar data for the second-largest publisher. \
# MAGIC I.e., find answers to the following:
# MAGIC
# MAGIC - Which publisher has the second-highest total sales in video games in North America, considering games released in years 2006-2015?
# MAGIC - Separating games released in different years and considering only this publisher and only games released in years 2006-2015, what are the total sales, in North America and globally, for each year? And how much of those global sales were for PlayStation 3 (PS3) games?

# COMMAND ----------

# Reuses the cached data and the ranking from Task 1.
secondNorthAmericanPublisher: str = topPublishers[1]["publisher"]

secondNorthAmericanPublisherSales: DataFrame = publisherYearlySales(secondNorthAmericanPublisher)

# COMMAND ----------

print(f"The publisher with the second-highest total video game sales in North America is: '{secondNorthAmericanPublisher}'")
print("Sales data for this publisher:")
secondNorthAmericanPublisherSales.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 3 - Cities around Tampere
# MAGIC
# MAGIC You are given a dataset containing the locations of cities around the world. The dataset is based on [World Cities Database](https://www.kaggle.com/datasets/max-mind/world-cities-database), and it is made available with [OPEN DATA LICENSE](https://www.kaggle.com/datasets/max-mind/world-cities-database?select=LICENSE.txt). For the assignment, the data was resaved in Parquet format. In addition, a dataset containing the ISO codes for all countries from [https://www.iban.com/country-codes](https://www.iban.com/country-codes) is given for the task. Note that the city dataset is from 2017 and could be partly outdated, and that it includes even small towns under the term city.
# MAGIC
# MAGIC The following folders in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2026-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2026gen2/path/shared/etag/%220x8DE33DC133306E1%22/defaultId//publicAccessVal/None) contain the data:
# MAGIC
# MAGIC - `assignment/cities/world_cities`: the world city dataset in Parquet format
# MAGIC - `assignment/cities/country_codes`: the country ISO codes in Parquet format
# MAGIC
# MAGIC Using the data, find the answers to the following:
# MAGIC
# MAGIC - What are the coordinates (longitude and latitude) for `Tampere`?
# MAGIC - Considering the area where the coordinates (both longitude and latitude) are within `4` degrees of Tampere's coordinates, \
# MAGIC   which countries have cities in this area, how many cities in each country are in this area, and what is the largest city by population in each country?
# MAGIC     - Give the answer as a data frame with the following format:
# MAGIC         | Column | Description |
# MAGIC         |-----|------|
# MAGIC         | Country | The full name of the country |
# MAGIC         | Cities  | The number of cities in the considered area |
# MAGIC         | Largest_city | The largest city by population |
# MAGIC     - Order the data frame such that the country with the highest number of cities is given first.
# MAGIC - How many cities in `Finland` are not included in the area considered in the previous question, and what is the largest Finnish city by population not in the considered area?

# COMMAND ----------

path = "wasbs://shared@tunics320f2026gen2.blob.core.windows.net/assignment/cities/"
# Both are read only once and cached, because Tasks 3, 4 and 5 use them repeatedly.
citiesDF = spark.read.parquet(path + "world_cities").cache()
countriesDF = spark.read.parquet(path + "country_codes").cache()

tampere = citiesDF.filter("City = 'Tampere' AND Country = 'fi'").first()
tampereLatitude: float = tampere.Latitude
tampereLongitude: float = tampere.Longitude

nearbyCities = citiesDF.filter(
    citiesDF.Latitude.between(tampereLatitude-4, tampereLatitude+4) &
    citiesDF.Longitude.between(tampereLongitude-4, tampereLongitude+4))


areaCitiesDF= nearbyCities.join(countriesDF, nearbyCities.Country == F.lower(countriesDF.iso2)).groupBy("name").agg(
    F.count("*").alias("Cities"),
    F.max_by("City", "population").alias("largest_city")
).withColumnRenamed("name", "country").orderBy("cities", ascending=False)

otherCities = citiesDF.filter(citiesDF.Country == "fi").exceptAll(nearbyCities)
otherFinnishCitiesCount: int = otherCities.count()
otherLargestFinnishCity: str = otherCities.orderBy("Population", ascending=False).first()["City"]

# COMMAND ----------

print(f"Coordinates for Tampere: latitude:  {tampereLatitude}")
print(f"                         longitude: {tampereLongitude}")
print("Cities around Tampere:")
areaCitiesDF.show(truncate=False)

# COMMAND ----------

print(f"The number of other cities in Finland: {otherFinnishCitiesCount}")
print(f"The largest of these cities is: {otherLargestFinnishCity}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 4 - Estimating middle points of countries
# MAGIC
# MAGIC Using the data from task 3 calculate two "naive" estimations for the middle points of each country:
# MAGIC
# MAGIC - For the first estimate, pick all the cities in the country and calculate their average `latitude` coordinate and the average `longitude` coordinate. The estimate for the countries middle point in this case will be these average coordinates.
# MAGIC - For the second estimate, use similar procedure of average latitude and longitude coordinates, but only use the `5` largest cities by population in each country for the calculation.
# MAGIC - Then, calculate the distance between these two middle point estimates in kilometres.
# MAGIC     - The given `haversine` function shows how to calculate the distance properly between two coordinates in a sphere.
# MAGIC - Finally, pick the `8` countries for which the distance between the estimated middle points are the largest.
# MAGIC
# MAGIC Give the final result as a data frame with the following format:
# MAGIC
# MAGIC | Column | Description |
# MAGIC |-----|------|
# MAGIC | Country | The full name of the country |
# MAGIC | Latitude1  | The estimated average latitude for the country using the location of all cities |
# MAGIC | Longitude1 | The estimated average longitude for the country using the location of all cities |
# MAGIC | Latitude2  | The estimated average latitude for the country using the location of the 5 largest cities |
# MAGIC | Longitude2 | The estimated average longitude for the country using the location of the 5 largest cities |
# MAGIC | distance   | The distance between the two coordinates in kilometres in `0.001 km` precision |
# MAGIC
# MAGIC Order the data frame such that the country with the largest distance is given first.

# COMMAND ----------

# returns the distance between points (lat1, lon1) and (lat2, lon2) in kilometers
# https://en.wikipedia.org/wiki/Haversine_formula
# NOTE: the original formula had a bug, and it was fixed on November 23 (either version can be used in submissions)
def haversine(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    R: float = 6378.1  # Equatorial radius of Earth in kilometers
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    deltaPhi = math.radians(lat2 - lat1)
    deltaLambda = math.radians(lon2 - lon1)

    a = (
        math.sin(deltaPhi / 2.0) ** 2 +
        math.cos(phi1) * math.cos(phi2) * math.sin(deltaLambda / 2.0) ** 2
    )

    return 2 * R * math.atan2(math.sqrt(a), math.sqrt(1 - a))

# COMMAND ----------

distance = F.udf(haversine, "double")

centers = center1.join(center2, "Country").dropna()

countryCentersDF: DataFrame = centers.join(
    countriesDF, centers.Country == F.lower(countriesDF.iso2)
).select(F.col("name").alias("Country"), "Latitude1", "Longitude1", "Latitude2", "Longitude2", F.round(distance("Latitude1", "Longitude1", "Latitude2", "Longitude2"), 3).alias("distance")
).orderBy("distance", ascending=False).limit(8)

# COMMAND ----------

countryCentersDF.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 5 - Cities in Nordic countries
# MAGIC
# MAGIC Using the data from task 3 and task 4 approaches to estimate the country middle points in two ways:
# MAGIC
# MAGIC - Find the two estimates for the country middle points for the five independent Nordic countries: `Finland`, `Sweden`, `Norway`, `Denmark`, and `Iceland`.
# MAGIC - Then, find the closest city with a population of at least `500` in each country for both middle point estimates. Include the population of these cities as well as the distance in kilometres to the estimate.
# MAGIC
# MAGIC Give the final result as a data frame with the following format:
# MAGIC
# MAGIC | Column | Description |
# MAGIC |--------|-------------|
# MAGIC | Country     | The full name of the country |
# MAGIC | City1       | The name of the city that is closest to the estimate based on all cities |
# MAGIC | Population1 | The population of the city that is closest to the estimate based on all cities |
# MAGIC | Distance1   | The distance from the city to the estimate based on all cities in kilometres in `0.001 km`precision |
# MAGIC | City2       | The name of the city that is closest to the estimate based on the 5 largest cities |
# MAGIC | Population2 | The population of the city that is closest to the estimate based on the 5 largest cities |
# MAGIC | Distance2   | The distance from the city to the estimate based on the 5 largest cities in kilometres in `0.001 km`precision |
# MAGIC
# MAGIC Order the data frame such that the countries are given in alphabetical order.

# COMMAND ----------

nordic = citiesDF.filter("Country IN ('fi','se','no','dk','is') AND Population >= 500").join(centers, "Country")

nordic = nordic.withColumn("Distance1", distance("Latitude", "Longitude", "Latitude1", "Longitude1"))
nordic = nordic.withColumn("Distance2", distance("Latitude", "Longitude", "Latitude2", "Longitude2"))

closest = nordic.groupBy("Country").agg(
    F.min_by("City", "Distance1").alias("City1"),
    F.min_by("Population", "Distance1").alias("Population1"),
    F.round(F.min("Distance1"), 3).alias("Distance1"),
    F.min_by("City", "Distance2").alias("City2"),
    F.min_by("Population", "Distance2").alias("Population2"),
    F.round(F.min("Distance2"), 3).alias("Distance2"))

nordicCitiesDF: DataFrame = closest.join(countriesDF, closest.Country == F.lower(countriesDF.iso2)).select(
    F.col("name").alias("Country"), "City1", "Population1", "Distance1", "City2", "Population2", "Distance2").orderBy("Country")

# COMMAND ----------

nordicCitiesDF.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 6 - Ice hockey data and the best goalscorers
# MAGIC
# MAGIC This task uses data on every shot, i.e., goal-scoring attempts, in all National Hockey League (NHL, ice hockey) matches starting from season 2021-12 and ending with the last completed season, 2025-26. Also included is data related to players playing at NHL. The data is from [https://moneypuck.com/data.htm](https://moneypuck.com/data.htm), and it is free to use for non-commercial purposes as long as MoneyPuck.com is credited.
# MAGIC
# MAGIC The following folders in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2026-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2026gen2/path/shared/etag/%220x8DE33DC133306E1%22/defaultId//publicAccessVal/None) contain the data:
# MAGIC
# MAGIC - `assignment/icehockey/shots`: the ice hockey game events, specifically shots, in Delta format
# MAGIC - `assignment/icehockey/players`: the ice hockey players in Delta format
# MAGIC
# MAGIC #### Background information on ice hockey and NHL
# MAGIC
# MAGIC Each NHL season is divided into regular season and playoff season. In the regular season the teams play up to 82 games with the best 16 teams continuing to the playoff season. During the playoff season the remaining teams are paired, and each pair play best-of-seven series of games to determine which team will advance to the next phase. Since there are 16 teams at the beginning of the playoffs, the eventual winner has to win four rounds of best-of-seven series.
# MAGIC
# MAGIC In ice hockey each game has a home team and an away team. The regular length of a game is three 20 minute periods, i.e. 60 minutes or 3600 seconds. The team that scores more goals in the regulation time wins the game. If the scoreline is even after regulation time, the game goes to overtime. In overtime the first goal ends the match. The length of the overtime is limited to 5 minutes in regular season games but in playoff games the overtime continues until a goal is scored.
# MAGIC
# MAGIC More information can be found, for example, for Wikipedia pages:
# MAGIC - [https://en.wikipedia.org/wiki/Ice_hockey](https://en.wikipedia.org/wiki/Ice_hockey)
# MAGIC - [https://en.wikipedia.org/wiki/National_Hockey_League](https://en.wikipedia.org/wiki/National_Hockey_League).
# MAGIC
# MAGIC Note that the actual point system for regular season will not be used in these tasks, and the dataset does not contain information on possible shoot-outs (which would happen in regular season games if overtime ends without a goal). \
# MAGIC Also, some shots, and even goals might be missing from the data. In these tasks, the results should be calculated only based on the given dataset.
# MAGIC
# MAGIC Some explanations for the columns in the shot data are given in the CSV file:
# MAGIC [https://peter-tanner.com/moneypuck/downloads/MoneyPuck_Shot_Data_Dictionary.csv](https://peter-tanner.com/moneypuck/downloads/MoneyPuck_Shot_Data_Dictionary.csv) \
# MAGIC And for the columns in the player data in the CSV file:
# MAGIC [https://peter-tanner.com/moneypuck/downloads/MoneyPuckDataDictionaryForPlayers.csv](https://peter-tanner.com/moneypuck/downloads/MoneyPuckDataDictionaryForPlayers.csv) \
# MAGIC Note that the dataset used in this assignment only contains some columns available from MoneyPuck.com website. \
# MAGIC And if the player id in the data is `0` (either for the player taking the shot or for the goalkeeper), it indicates that no player was directly involved in the shot (either as the shooter or as the goalkeeper).
# MAGIC
# MAGIC #### The task
# MAGIC
# MAGIC Using the provided ice hockey data
# MAGIC
# MAGIC - For each season, find all players who have scored at least `60` goals during the season (including both the regular season and the playoffs).
# MAGIC     - Include the player name, nationality, the total number of games they played within the season, and the total number of goals they scored.
# MAGIC     - Player is to be considered to have played in a game if they have at least one shot (even if the shot was a miss).
# MAGIC
# MAGIC Give the result as a data frame with the following format:
# MAGIC
# MAGIC | Column | Description |
# MAGIC |--------|-------------|
# MAGIC | season     | The season (`2021`, `2022`, ...) |
# MAGIC | player      | The name of the player |
# MAGIC | nationality | The nationality of the player |
# MAGIC | games       | The total number of games the player played during the season |
# MAGIC | goals       | The total number of goals the player scored during the season |
# MAGIC
# MAGIC Order the data frame such that the earlier seasons come first, and within the seasons the player who has scored the most goals come first. \
# MAGIC And finally by the highest number of played games if the number of scored goals are equal for multiple players in the same season.

# COMMAND ----------

bestGoalScorersDF: DataFrame = ???

# COMMAND ----------

bestGoalScorersDF.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 7 - The best goalkeepers
# MAGIC
# MAGIC Using the ice hockey data from task 6, find the top-10 goalkeepers using the following criteria:
# MAGIC
# MAGIC - a goalkeeper is considered to have a played in a game only if they have been involved in at least `10` shots that were directed to the goal (`SHOT` or `GOAL`)
# MAGIC - a goalkeeper is considered to have properly participated in a season if they have played in at least `10` games during the season
# MAGIC - only goalkeepers who have properly participated in at least `3` seasons should be considered
# MAGIC - only data from games and seasons where the previous criteria are fulfilled should be considered when determining the top-10 overall goalkeepers
# MAGIC - the best goalkeeper is the one that has the highest save percentage, i.e., the highest ratio for saves over total goal-directed shots
# MAGIC
# MAGIC Give the result as a data frame containing the top-10 goalkeepers with the following format:
# MAGIC
# MAGIC | Column | Description |
# MAGIC |--------|-------------|
# MAGIC | player         | The name of the goalkeeper |
# MAGIC | nationality    | The nationality of the goalkeeper |
# MAGIC | seasons        | The number of seasons the goalkeeper was considered to properly participated in |
# MAGIC | shots          | The total number of shots on goal that the goalkeeper was involved in |
# MAGIC | savePercentage | The save percentage for the goalkeeper, i.e., the ratio of saves over total shots on goal in percentage (given with three decimal precision) |
# MAGIC
# MAGIC Order the data frame based on the highest save percentage first.

# COMMAND ----------

bestGoalKeepersDF: DataFrame = ???

# COMMAND ----------

bestGoalKeepersDF.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 8 - The game results
# MAGIC
# MAGIC Using the ice hockey data from task 6, find the results, i.e., the number of goals scored by the teams, of each game in the dataset. \
# MAGIC Also, find the details (event type, time, and involved team) for the last shot event in each game.
# MAGIC
# MAGIC Give the result as a data frame with the following format:
# MAGIC
# MAGIC | Column | Description |
# MAGIC |--------|-------------|
# MAGIC | season        | The season for the game |
# MAGIC | game_id       | The id for the game |
# MAGIC | isPlayoffGame | `1` if the game was a playoff game, `0` for regular season game |
# MAGIC | homeTeam      | The code for the home team in the game |
# MAGIC | awayTeam      | The code for the away team in the game |
# MAGIC | homeGoals     | The number of goals scored by the home team in the game |
# MAGIC | awayGoals     | The number of goals scored by the away team in the game |
# MAGIC | lastEvent     | Struct type that has the details for the last event (shot) in the game |
# MAGIC
# MAGIC The `lastEvent` column should have the following subfields:
# MAGIC
# MAGIC | Field | Description |
# MAGIC |-------|-------------|
# MAGIC | event | The event type |
# MAGIC | time  | The time of the event in seconds from the start of the game |
# MAGIC | team  | The code for the team making the shot |

# COMMAND ----------

gameDF: DataFrame = ???

# COMMAND ----------

print("Example results:")
gameDF.filter(
    ((F.col("season") == 2021) & (F.col("game_id") == 20516)) |
    ((F.col("season") == 2022) & (F.col("game_id") == 20477)) |
    ((F.col("season") == 2023) & (F.col("game_id") == 20152)) |
    ((F.col("season") == 2024) & (F.col("game_id") == 20809)) |
    ((F.col("season") == 2025) & (F.col("game_id") == 30174))
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 9 - The best teams
# MAGIC
# MAGIC Using the ice hockey data from task 6 and the game results from task 8, determine the following for the regular season and the playoffs:
# MAGIC
# MAGIC #### Regular season
# MAGIC
# MAGIC Find the `3` best teams in each regular season with the teams win-draw-loss statistics as well as the goal difference.
# MAGIC
# MAGIC - A team wins a game if they score more goals than their opponent.
# MAGIC - If both teams score the same number of goals, the game is considered to end in a draw.
# MAGIC - And if a teams scores fewer goals than the opponent, the team loses the game.
# MAGIC - The goal difference over the season is calculated as the difference between the total number of goals scored by the team and the total number of goals scored against the team in all matches during the regular season.
# MAGIC - The following criteria should be used when determining the order of the teams in the regular season:
# MAGIC     1. the highest number of game wins
# MAGIC     2. the highest number of drawn games
# MAGIC     3. the highest goal difference
# MAGIC     - Note that the above definition does not follow the real criteria used in NHL.
# MAGIC
# MAGIC Give the result as a data frame with the following format:
# MAGIC
# MAGIC | Column | Description |
# MAGIC |--------|-------------|
# MAGIC | season         | The season |
# MAGIC | position       | The position the team achieved in the season |
# MAGIC | team           | The code for the team |
# MAGIC | games          | The number of games the team played in the season |
# MAGIC | wins           | The number of won games the team had in the season |
# MAGIC | draws          | The number of drawn games the team had in the season |
# MAGIC | losses         | The number of lost games the team had in the season |
# MAGIC | goalDifference | The goal difference for the team in the season |
# MAGIC
# MAGIC Order the data frame based on the season and position (earlier season and better position first).
# MAGIC
# MAGIC #### Playoff finals
# MAGIC
# MAGIC For each season, find the two teams that played against each other in the final playoff pairing of the season. \
# MAGIC The winner of this pairing was the overall winner of the season. \
# MAGIC Determine also the number of wins each team had in the final matchup.
# MAGIC
# MAGIC Give the result as a data frame with the following format:
# MAGIC
# MAGIC | Column | Description |
# MAGIC |--------|-------------|
# MAGIC | season    | The season |
# MAGIC | winner    | The code for the team that won the season |
# MAGIC | runner-up | The code for the team that lost the playoff finals |
# MAGIC | result    | A string showing the number of wins for each team in the final (either `4-0`, `4-1`, `4-2`, or `4-3`) |
# MAGIC
# MAGIC Order the data frame based on the season (earlier season first).

# COMMAND ----------

regularSeasonDF: DataFrame = ???

playoffFinalDF: DataFrame = ???

# COMMAND ----------

print("Top 3 teams in regular seasons:")
regularSeasonDF.show(truncate=False)

# COMMAND ----------

print("Playoff final results:")
playoffFinalDF.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 10 - General information
# MAGIC
# MAGIC Answer the following questions.
# MAGIC
# MAGIC Remember that using AI and collaborating with other students outside your group is allowed as long as the usage and collaboration is documented.<br>
# MAGIC However, every member of the group should have some contribution to the assignment work.
# MAGIC
# MAGIC 1. Who were your group members and their contributions to the work?
# MAGIC     - Solo groups can ignore this question.
# MAGIC
# MAGIC 2. Did you use AI tools while doing the assignment?
# MAGIC     - Which ones, did they help, and how did they help?
# MAGIC
# MAGIC 3. Did you work with students outside your assignment group?
# MAGIC     - Who or which group? And to what extent? (only extensive collaboration need to reported)

# COMMAND ----------

# MAGIC %md
# MAGIC ???

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 1 - Optimized and correct solutions to the basic tasks
# MAGIC
# MAGIC - This advanced task 1 will be graded for every group with 0-20 course points.
# MAGIC
# MAGIC Use the tools Spark offers effectively and avoid unnecessary operations in the code for the basic tasks.
# MAGIC
# MAGIC A couple of things to consider (**not** a complete list):
# MAGIC
# MAGIC - Consider using explicit schemas when dealing with CSV data sources.
# MAGIC - Consider only including those columns from a data source that are actually needed.
# MAGIC - Filter unnecessary rows whenever possible to get smaller datasets.
# MAGIC - Avoid collect or similar expensive operations for large datasets.
# MAGIC - Consider using explicit caching if some data frame is used repeatedly.
# MAGIC - Avoid unnecessary expensive shuffling (for example, grouping, joining, or sorting) operations.
# MAGIC - Avoid unnecessary actions (count, show, etc.) that are not needed for the task.
# MAGIC
# MAGIC In addition to the effectiveness of your solutions, the correctness of the solution logic will be considered when determining the grade for advanced task 1.
# MAGIC "A close enough" solution with some logic fails might be enough to have an accepted group assignment, but those failings are likely to lower the score for this task. Errors that prevent the grader for running your code without modifications, can be severely penalized.
# MAGIC
# MAGIC It is okay to have your own test code that would fall into category of "ineffective usage" or "unnecessary operations" while doing the assignment tasks. However, for the final Moodle submission you should comment out or delete such code (and test that you have not broken anything when doing the final modifications). Any commented code will not be considered if there exists a working solution for the task. However, explanatory comments can help the grades understand your solution.
# MAGIC
# MAGIC Note, that you should not do the basic tasks again for this advanced task, but instead modify your basic task code with more efficient versions.
# MAGIC
# MAGIC You are encouraged to create a text cell below this one and describe what optimizations you have done.<br>
# MAGIC This might help the grader to better recognize how skilled your work with the basic tasks has been.