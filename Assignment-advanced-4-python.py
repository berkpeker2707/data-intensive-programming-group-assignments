# Databricks notebook source
# MAGIC %md
# MAGIC Copyright 2026 Tampere University<br>
# MAGIC This notebook and software was developed for a Tampere University course COMP.CS.320.<br>
# MAGIC This source code is licensed under the MIT license. See LICENSE in the exercise repository root directory.<br>
# MAGIC Author(s): Ville Heikkilä \([ville.heikkila@tuni.fi](mailto:ville.heikkila@tuni.fi))

# COMMAND ----------

# MAGIC %md
# MAGIC # COMP.CS.320 - Group assignment - Advanced task 4
# MAGIC
# MAGIC This is the **Python** version of the optional advanced task 4.<br>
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
# MAGIC     - This notebook is for **advanced task 4**
# MAGIC - Moodle submission for the group

# COMMAND ----------

# Add any required imports here
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# to avoid problems with time zone conversions
spark.conf.set("spark.sql.session.timeZone", "Europe/Helsinki")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 4 - Preliminary - Data preparation
# MAGIC
# MAGIC This advanced task as a whole involves experimenting with the classifiers provided by the Spark machine learning library. \
# MAGIC This preliminary task involves preparing and cleaning the data that will be used in the following machine learning cases.
# MAGIC
# MAGIC ##### Background information related to the data source
# MAGIC
# MAGIC As part of Tampere University research projects [ProCem](https://www.senecc.fi/projects/procem-2) and [ProCemPlus](https://www.senecc.fi/projects/procemplus) various data from the Kampusareena building at Hervanta campus was gathered. In addition, data from several other sources were gathered in the projects. The other data sources included, for example, the electricity market prices and the weather measurements from a weather station located at the Sähkötalo building at Hervanta. The data gathering system developed in the projects is still running and gathering data.
# MAGIC
# MAGIC #### Raw data description
# MAGIC
# MAGIC The folder `assignment/kampusareena` in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2026-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2026gen2/path/shared/etag/%220x8DE33DC133306E1%22/defaultId//publicAccessVal/None) contains measurements from Hervanta campus.
# MAGIC
# MAGIC The dataset is given in Parquet format, and it contains data from a period of 6 months, from May 2025 to October 2025.<br>
# MAGIC
# MAGIC Each row contains one measurement with three columns:
# MAGIC
# MAGIC - `name`: A long name for the measurement, for example, `kampusareena/elevator_01/power`, for measuring the electricity power consumed by the first elevator on Kampusareena.
# MAGIC - `time`: A timestamp for the measurement given using Unix time in millisecond precision.
# MAGIC - `value`: The measurement value. All values are one-minute averages.
# MAGIC
# MAGIC Some of the included measurement values are invalid, for example, some values are given as text `NaN` or a some other values that cannot be converted into valid numbers. There can also be some large (physically impossible) negative values included. Small negative are possible, for example, outdoor temperature can be negative or solar panel power is shown as negative during nighttime when no power is produced.
# MAGIC
# MAGIC ##### The preliminary task
# MAGIC
# MAGIC - Clean the data by removing all invalid measurements and also remove any duplicated measurements. \
# MAGIC   All valid measurements are given using units shown in the target data frame section, so no unit conversion will be required for them.
# MAGIC - Convert the given unix time timestamps to the data frame TimestampType. \
# MAGIC   The timezone setting in the import cell should force all the converted times to be given in Finnish local time as intended.
# MAGIC - Modify the measurement names to follow naming convention used in the target data frame. \
# MAGIC   The target data frame structure and descriptions show all the available measurements in the "raw" data. \
# MAGIC   It is up to you to determine how to get from the original long names to the target names.
# MAGIC - Transform the original data from one measurement per row to the target data frame \
# MAGIC   where each row is for one unique timestamp along with all the measurement values for that timestamp. \
# MAGIC   Any timestamp for which there is at least one valid measurement value should be included in the result. \
# MAGIC   For these timestamps, if some measurement values are missing or invalid, they should be set to `null` (or `None`).
# MAGIC
# MAGIC The order on how to do the data preparation steps and to get to the target data frame is up to you.
# MAGIC
# MAGIC ##### The target data frame
# MAGIC
# MAGIC The target of this preliminary task is to gather all possible valid data into a data frame, `measurementsDF`. \
# MAGIC The data frame should have one row for each timestamp that has at least one valid measurement value \
# MAGIC and the following column structure.
# MAGIC
# MAGIC | column name        | column type   | description |
# MAGIC | ------------------ | ------------- | ----------- |
# MAGIC | timestamp          | timestamp     | The timestamp for this row's measurements |
# MAGIC | temperature        | double        | The temperature measured by the weather station on top of Sähkötalo (`°C`) |
# MAGIC | humidity           | double        | The humidity measured by the weather station on top of Sähkötalo (`%`) |
# MAGIC | power_water_cooling_01 | double    | The electricity power consumed by the first water cooling machine on Kampusareena (`W`) |
# MAGIC | power_water_cooling_02 | double    | The electricity power consumed by the second water cooling machine on Kampusareena (`W`) |
# MAGIC | power_ventilation  | double        | The electricity power consumed by the ventilation machinery on Kampusareena (`W`) |
# MAGIC | power_elevator_01  | double        | The electricity power consumed by the first elevator on Kampusareena (`W`) |
# MAGIC | power_elevator_02  | double        | The electricity power consumed by the second elevator on Kampusareena (`W`) |
# MAGIC | power_ev_charging  | double        | The electricity power consumed by the electric vehicle charging station on Kampusareena (`W`) |
# MAGIC | power_solar_plant  | double        | The total electricity power produced by the solar panels on Kampusareena (`W`) |

# COMMAND ----------

measurementsDF: DataFrame = ???

# COMMAND ----------

print(f"Example data: (total rows: {measurementsDF.count()})")
measurementsDF \
    .filter((F.col("timestamp") == "2025-05-15T12:34") | (F.col("timestamp") == "2025-06-16T13:45") | (F.col("timestamp") == "2025-07-17T14:56") |
            (F.col("timestamp") == "2025-09-19T16:18") | (F.col("timestamp") == "2025-10-20T17:29") | (F.col("timestamp") == "2025-08-11T22:24") |
            (F.col("timestamp") == "2025-06-14T13:51") | (F.col("timestamp") == "2025-08-15T10:50") | (F.col("timestamp") == "2025-10-22T22:14")) \
    .select("timestamp", "temperature", "humidity", "power_elevator_01", "power_elevator_02", "power_ev_charging",
            "power_ventilation", "power_water_cooling_01", "power_water_cooling_02", "power_solar_plant") \
    .orderBy(F.col("timestamp").asc()) \
    .show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 4 - Case 1 - Predicting the hour of the day
# MAGIC
# MAGIC #### General guide for each case in advanced task 4
# MAGIC
# MAGIC - Use the result data frame from the preliminary task as the starting point.
# MAGIC - Calculate any values that are not yet explicitly available, but are needed for the case.
# MAGIC - Clean the data and remove any rows that contain missing values (i.e., null values), in the columns that are needed for the case.
# MAGIC - Split the dataset into training and test parts.
# MAGIC - Train a machine learning model using a [Random forest classifier](https://spark.apache.org/docs/4.0.4/ml-classification-regression.html#random-forests) with the case-specific inputs and labels.
# MAGIC - Evaluate the accuracy of the trained model using the test part of the dataset according to the case-specific instructions.
# MAGIC
# MAGIC In all cases, you are free to choose the training parameters as you wish. However, don't pick parameters that make the training take a very long time (even if it would produce a more accurate model). The computing cluster is not optimized for running machine learning tasks.<br>
# MAGIC Also, note that it is advisable that while you are building your task code to only use a portion of the full 6-month dataset in the initial experiments.
# MAGIC
# MAGIC #### Case 1 - Predicting hour of the day
# MAGIC
# MAGIC - Train a model to predict the **hour of the day** based on `temperature`, `humidity`, the `total power consumption`, and the `power produced by the solar panels`.
# MAGIC     - the total power consumption is the sum of the all six power consumption values
# MAGIC - Evaluate the accuracy of the trained model by calculating the accuracy percentage, i.e., how often it predicts the correct value, and by calculating the average hour difference between the predicted and actual hour of the day
# MAGIC     - For the accuracy measurement, you can use the Spark built-in multi-class classification evaluator, or calculate it by yourself using the prediction data frame.
# MAGIC     - For the average hour difference, consider the cyclic nature of the hour of day, i.e., for this case the difference between hours 22 and 3 is 5, the same difference as there would be between hours 17 and 22.

# COMMAND ----------

case1Accuracy: float = ???

case1AvgHourDiff: float = ???

# COMMAND ----------

print(f"The overall accuracy of the hour prediction model: {round(case1Accuracy*100, 2)} %")
print(f"The average hour difference between the predicted and actual hour of the day: {case1AvgHourDiff}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 4 - Case 2 - Predicting whether it is a weekend or not
# MAGIC
# MAGIC - Train a model to predict whether it is a **weekend** (Saturday or Sunday) or a weekday (Monday-Friday) based on five power values:
# MAGIC     - the total water cooling machine power consumption, i.e., the sum of the power consumptions values for the two water cooling machines
# MAGIC     - the ventilation machine power consumption
# MAGIC     - the total elevator power consumption, i.e., the sum of the power consumption values for the two elevators
# MAGIC     - the electric vehicle charging station power consumption
# MAGIC     - the power production value for the solar panels
# MAGIC - Evaluate the accuracy of the trained model by calculating the accuracy percentage, i.e., how often it predicts the correct value, and by calculating how accurate the prediction is for each separate day of the week.
# MAGIC     - For the accuracy measurement, you can use the Spark built-in multi-class classification evaluator, or calculate it by yourself using the prediction data frame.
# MAGIC     - For the separate day of the week accuracy, calculate the accuracy for predictions where the actual day was Monday, and the same for Tuesday, ...

# COMMAND ----------

case2Accuracy: float = ???

case2AccuracyDF: DataFrame = ???

# COMMAND ----------

print(f"The overall accuracy of the weekend prediction model is {round(case2Accuracy*100, 2)} %")
print("Accuracy (in percentages) of the weekend predictions based on the day of the week:")
case2AccuracyDF.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 4 - Case 3 - Predicting the device type
# MAGIC
# MAGIC - Train a model to predict the **device type** based on the two weather values, `temperature` and `humidity`, two timestamp related values, the `hour` and the `month`, and a `power value` from a device.
# MAGIC     - the power values should be divided into five categories, i.e., device types:
# MAGIC         - `elevator`: for the sum of the power consumption values for the two elevators
# MAGIC         - `ev_charging`: for the electric vehicle charging station power consumption
# MAGIC         - `solar_plant`: the power production value for the solar panels
# MAGIC         - `ventilation`: the ventilation machine power consumption
# MAGIC         - `water_cooling`: the sum of the power consumptions values for the two water cooling machines
# MAGIC - Evaluate the accuracy of the trained model by calculating the accuracy percentage, i.e., how often it predicts the correct value, and by calculating how accurate the prediction is for each separate device type.
# MAGIC     - For the accuracy measurement, you can use the Spark built-in multi-class classification evaluator, or calculate it by yourself using the prediction data frame.
# MAGIC     - For the separate device type accuracy, calculate the accuracy for predictions where the power values were for elevators, and the same for the ventilation, ...

# COMMAND ----------

case3Accuracy: float = ???

case3AccuracyDF: DataFrame = ???

# COMMAND ----------

print(f"The overall accuracy of the device type prediction model is {round(case3Accuracy*100, 2)} %")
print("Accuracy (in percentages) of the device predictions based on the device:")
case3AccuracyDF.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 4 - Case 4 - Own predictions
# MAGIC
# MAGIC Create your own case to study with the provided data.
# MAGIC
# MAGIC - you can decide on the input information yourself
# MAGIC - you can decide the predicted attribute yourself
# MAGIC - the complexity of the created case should be comparable to the other given cases
# MAGIC - you can try some other classifier besides random forest for this case if you want
# MAGIC - in your answer, explain what you are trying to do
# MAGIC - don't be too ambitious with the classifier settings, the computing cluster is not optimized for machine learning tasks

# COMMAND ----------

???

# COMMAND ----------

# MAGIC %md
# MAGIC ## General information
# MAGIC
# MAGIC Add any group work and AI related information about the Advanced task 4 to the Basic tasks notebook (Basic Task 10, General information).