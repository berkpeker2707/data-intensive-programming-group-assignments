# Databricks notebook source
# MAGIC %md
# MAGIC Copyright 2026 Tampere University<br>
# MAGIC This notebook and software was developed for a Tampere University course COMP.CS.320.<br>
# MAGIC This source code is licensed under the MIT license. See LICENSE in the exercise repository root directory.<br>
# MAGIC Author(s): Ville Heikkilä \([ville.heikkila@tuni.fi](mailto:ville.heikkila@tuni.fi))

# COMMAND ----------

# MAGIC %md
# MAGIC # COMP.CS.320 - Group assignment - Advanced task 2
# MAGIC
# MAGIC This is the **Python** version of the optional advanced task 2.<br>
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
# MAGIC     - This notebook is for **advanced task 2**
# MAGIC - Moodle submission for the group

# COMMAND ----------

# Add any required imports here
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 2 - Wikipedia articles
# MAGIC
# MAGIC The folder `assignment/wikipedia` in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2026-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2026gen2/path/shared/etag/%220x8DE33DC133306E1%22/defaultId//publicAccessVal/None) contains a number of the longest Wikipedia articles ([https://en.wikipedia.org/w/index.php?title=Special:LongPages](https://en.wikipedia.org/w/index.php?title=Special:LongPages)).<br>
# MAGIC For this task, a selection of the most recent versions of the articles were extracted using Wikipedia's export tool: [https://en.wikipedia.org/wiki/Special:Export](https://en.wikipedia.org/wiki/Special:Export)
# MAGIC
# MAGIC The following subfolders can be found in the `wikipedia` folder:
# MAGIC
# MAGIC - `xml`
# MAGIC     - Some Wikipedia articles in XML format as they were given by Wikipedia's export tool.
# MAGIC - `txt`
# MAGIC     - More Wikipedia articles in raw text format with only the text content. \
# MAGIC       One article per file with each filename based on the title of the Wikipedia article.
# MAGIC - `metadata_txt`
# MAGIC     - Metadata for the Wikipedia articles provided in raw text format.
# MAGIC
# MAGIC #### Definition for a word to be considered in these tasks
# MAGIC
# MAGIC A word is to be considered (and included in the counts) in these tasks if<br>
# MAGIC
# MAGIC - when the following punctuation characters are removed: '`.`', '`,`', '`!`', '`?`', '`(`', '`)`', '`[`', '`]`', '`{`', '`}`',<br>
# MAGIC - and all letters have been changed to lower case, i.e., `A` -> `a`, ...
# MAGIC
# MAGIC the word fulfils the following conditions:
# MAGIC
# MAGIC - the word contains only letters in the English alphabet: '`a`', ..., '`z`'
# MAGIC - the word is at least 5 letters long
# MAGIC - the word is not the English word for a specific month:<br>
# MAGIC     `january`, `february`, `march`, `april`, `may`, `june`, `july`, `august`, `september`, `october`, `november`, `december`
# MAGIC - the word in not the English word for a specific season: `summer`, `autumn`, `winter`, `spring`
# MAGIC
# MAGIC For example, words `(These` and `country,` would be valid words to consider with these rules (as `these` and `country`).
# MAGIC
# MAGIC In this task, you can assume that each line in an article is separated by the new line character, '`\n`'.<br>
# MAGIC And that each word in a line is separated by at least one of the following characters:
# MAGIC
# MAGIC - a standard space character, '` `'
# MAGIC - a tab character, '`\t`'
# MAGIC - a hyphen character (minus), '`-`'
# MAGIC - a plus character, '`+`'
# MAGIC - a colon character, '`:`'
# MAGIC - a semicolon character, '`;`'
# MAGIC
# MAGIC The removal of the mentioned punctuation characters (`.`, `,`, ...) should be done before the considering the word splitting.
# MAGIC
# MAGIC #### The tasks
# MAGIC
# MAGIC Load the content of the Wikipedia articles, and find the answers to the following questions using the presented criteria for a word:
# MAGIC
# MAGIC - What are the 10 most frequent words across all included articles? And how many articles contained each of these words?
# MAGIC     - Give the answer as a data frame with columns `word`, `title_count`, and `word_count` (the total word count).
# MAGIC - In which articles does the word `software` appear more than 6 times?
# MAGIC     - Give the answer as a list of articles titles.
# MAGIC - What are the 10 longest words that appear in at least 10% of the articles?
# MAGIC     - And the same for at least 25%, 50%, 75%, 90%, and 95% of the articles.
# MAGIC     - Words that have the same length should be ranked alphabetically.
# MAGIC     - Give the answer as a data frame with columns `rank`, `word_10`, `word_25`, `word_50`, `word_75`, `word_90`, and `word_95`.
# MAGIC - What are the 6 most frequent words per article in the articles last updated before October 8, 2026?
# MAGIC     - Consider only articles that have at least `100 000` characters in the result.
# MAGIC     - In the answer, include the title and the date for the article, as well as the full character count for the article.
# MAGIC     - Words that appear with the same frequency should be ranked alphabetically.
# MAGIC     - Give the answer as a data frame with columns `title`, `date`, `characters`, `word_1`, `word_2`, `word_3`, `word_4`, `word_5`, and `word_6`
# MAGIC         - where `word_1` would correspond to the most frequent word in the article, `word_2` the second most frequent word, ...
# MAGIC
# MAGIC Even though the tasks ask for data frame answers, RDDs or Datasets can be helpful. However, their use is optional. \
# MAGIC (Edit: the condition of articles having at least 100 000 characters for the last question added November 22)

# COMMAND ----------

# required data (student berk added this cell)
BASE_PATH = "wasbs://shared@tunics320f2026gen2.blob.core.windows.net/assignment/wikipedia"

EXCLUDED_WORDS = [
    "january", "february", "march", "april", "may", "june", "july",
    "august", "september", "october", "november", "december",
    "summer", "autumn", "winter", "spring",
]

# COMMAND ----------

# required functions and dataframes (again, student berk added this cell)
def make_join_key(col):
    # normalized join key by dropping escapes (url), lower case, keep only letters and digits
    return F.regexp_replace(
        F.lower(F.regexp_replace(col, r"%[0-9A-Fa-f]{2}", "")), r"[^a-z0-9]", ""
    )


# XML articles
xmlArticlesDF: DataFrame = (
    spark.read
    .format("xml")
    .option("rowTag", "page")
    .option("inferSchema", "false")
    .load(f"{BASE_PATH}/xml")
    .select(
        F.col("title").alias("title"),
        F.to_date(F.substring(F.col("revision.timestamp"), 1, 10)).alias("date"),
        F.col("revision.text._VALUE").alias("text"),
    )
)

# raw text articles, one article per file, title taken from the file name
txtFilesDF: DataFrame = (
    spark.read
    .text(f"{BASE_PATH}/txt", wholetext=True)
    .select(
        F.trim(F.regexp_replace(
            F.regexp_replace(F.col("_metadata.file_name"), r"\.txt$", ""), "_", " "
        )).alias("title_from_file_name"),
        F.col("value").alias("text"),
    )
    .withColumn("join_key", make_join_key(F.col("title_from_file_name")))
)

# metadata for the raw text articles such as title and last update date
# assumes one metadata block per file, with a "title" line and a yyyy-mm-dd timestamp.
metadataDF: DataFrame = (
    spark.read
    .text(f"{BASE_PATH}/metadata_txt", wholetext=True)
    .select(
        F.regexp_extract("value", r"(?im)^\s*title\s*[:=]\s*(.+?)\s*$", 1).alias("title_from_metadata"),
        F.coalesce(
            F.nullif(F.regexp_extract(
                "value", r"(?i)(?:timestamp|date|updated|modified)\D{0,30}(\d{4}-\d{2}-\d{2})", 1
            ), F.lit("")),
            F.nullif(F.regexp_extract("value", r"(\d{4}-\d{2}-\d{2})", 1), F.lit("")),
        ).alias("date_text"),
    )
    .filter(F.col("title_from_metadata") != "")
    .withColumn("join_key", make_join_key(F.col("title_from_metadata")))
    .select("join_key", "title_from_metadata", F.to_date("date_text").alias("date"))
    .dropDuplicates(["join_key"])
)

txtArticlesDF: DataFrame = (
    txtFilesDF
    .join(metadataDF, on="join_key", how="left")
    .select(
        F.coalesce(F.col("title_from_metadata"), F.col("title_from_file_name")).alias("title"),
        F.col("date"),
        F.col("text"),
    )
)

articlesDF: DataFrame = (
    xmlArticlesDF
    .unionByName(txtArticlesDF)
    .filter(F.col("text").isNotNull())
    .dropDuplicates(["title"])
    .withColumn("characters", F.length("text"))
    .cache()
)

totalArticleCount: int = articlesDF.count()

# words according to the task definition:
# remove . , ! ? ( ) [ ] { }, lower case, split by space / tab / - / + : ; and line breaks,
# keep only a-z words with at least 5 letters that are not months or seasons
wordCountPerArticleDF: DataFrame = (
    articlesDF
    .select(
        "title",
        F.explode(
            F.split(
                F.lower(F.regexp_replace("text", r"[.,!?()\[\]{}]", "")),
                r"[ \t\n+:;-]+",
            )
        ).alias("word"),
    )
    .filter(F.col("word").rlike("^[a-z]{5,}$"))
    .filter(~F.col("word").isin(EXCLUDED_WORDS))
    .groupBy("title", "word")
    .agg(F.count(F.lit(1)).alias("count_in_article"))
    .cache()
)

# number of articles containing each word and the total count of each word
wordSummaryDF: DataFrame = (
    wordCountPerArticleDF
    .groupBy("word")
    .agg(
        F.count(F.lit(1)).alias("title_count"),
        F.sum("count_in_article").alias("word_count"),
    )
    .cache()
)

# COMMAND ----------

tenMostFrequentWordsDF: DataFrame = (
    wordSummaryDF
    .orderBy(F.desc("word_count"), F.asc("word"))
    .limit(10)
    .select("word", "title_count", "word_count")
)

# COMMAND ----------

print("Top 10 most frequent words across all articles:")
tenMostFrequentWordsDF.show(truncate=False)

# COMMAND ----------

softwareArticles: list[str] = [
    row.title
    for row in (
        wordCountPerArticleDF
        .filter((F.col("word") == "software") & (F.col("count_in_article") > 6))
        .select("title")
        .orderBy("title")
        .collect()
    )
]

# COMMAND ----------

print("Articles in alphabetical order where the word 'software' appears more than 6 times:")
for title in softwareArticles:
    print(f" - {title}")

# COMMAND ----------


# constants
PERCENT_LIMITS: list[int] = [10, 25, 50, 75, 90, 95]
WORDS_PER_COLUMN: int = 10

# in 100 articles, if a word appears 50 times, thn the percentage is 50.
# percent limit -> its 10 longest words, e.g. 10 -> ["telecommunications", ...]
longestWordsByPercent: dict[int, list[str]] = {}

for percentLimit in PERCENT_LIMITS:
    # how many articles a word must appear in, e.g. 250 articles and 10 % -> 25 articles
    minArticleCount: float = totalArticleCount * percentLimit / 100

    commonWordsDF: DataFrame = wordSummaryDF.filter(F.col("title_count") >= minArticleCount)

    # order longest first, alphabetically
    longestCommonWordsDF: DataFrame = (
        commonWordsDF
        .orderBy(F.length("word").desc(), F.col("word").asc())  
        .limit(WORDS_PER_COLUMN)
    )

    longestWordsByPercent[percentLimit] = [row.word for row in longestCommonWordsDF.collect()]

# Build the result table one row (= one rank) at a time
# ranking them according to length and number of words
resultRows: list[list] = []
for rank in range(1, WORDS_PER_COLUMN + 1):
    resultRow = [rank]
    for percentLimit in PERCENT_LIMITS:
        resultRow.append(longestWordsByPercent[percentLimit][rank - 1])
    resultRows.append(resultRow)

resultColumnNames: list[str] = ["rank"] + [f"word_{percentLimit}" for percentLimit in PERCENT_LIMITS]

longestWordsDF: DataFrame = spark.createDataFrame(resultRows, resultColumnNames)

# COMMAND ----------

print("The longest words appearing in at least 10%, 25%, 50%, 75, 90%, and 95% of the articles:")
longestWordsDF.show(truncate=False)

# COMMAND ----------

WORDS_PER_ARTICLE: int = 6

oldLongArticlesDF: DataFrame = (
    articlesDF
    .filter(F.col("date") < F.lit("2026-10-08").cast("date"))
    .filter(F.col("characters") >= 100000)
    .select("title", "date", "characters")
)

wordRankInArticleWindow = Window.partitionBy("title").orderBy(F.desc("count_in_article"), F.asc("word"))

topWordsPerArticleDF: DataFrame = (
    wordCountPerArticleDF
    .join(oldLongArticlesDF.select("title"), on="title", how="left_semi")
    .withColumn("rank", F.row_number().over(wordRankInArticleWindow))
    .filter(F.col("rank") <= WORDS_PER_ARTICLE)
    .groupBy("title")
    .pivot("rank", list(range(1, WORDS_PER_ARTICLE + 1)))
    .agg(F.first("word"))
)

frequentWordsDF: DataFrame = (
    oldLongArticlesDF
    .join(topWordsPerArticleDF, on="title", how="inner")
    .select(
        "title",
        "date",
        "characters",
        *[F.col(str(i)).alias(f"word_{i}") for i in range(1, WORDS_PER_ARTICLE + 1)],
    )
    .orderBy("date", "title")
)

# COMMAND ----------

print("Top 6 most frequent words per article (excluding forbidden words) in articles last updated before October 8, 2026:")
frequentWordsDF.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## General information
# MAGIC
# MAGIC Add any group work and AI related information about the Advanced task 2 to the Basic tasks notebook (Basic Task 10, General information).
# MAGIC - This task is done by Berk alone, and Berk (which is I) used LLM (Anthropic's Claude) for help and to help optimize the code.