from dotenv import load_dotenv
import os

# LOADING ENVIRONMENT VARIABLES

load_dotenv()

AZURE_ACCOUNT_NAME = os.getenv("AZURE_ACCOUNT_NAME")
AZURE_ACCOUNT_KEY = os.getenv("AZURE_ACCOUNT_KEY")
AZURE_CONTAINER_NAME = os.getenv("AZURE_CONTAINER_NAME")

# Windows Hadoop settings
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["hadoop.home.dir"] = "C:\\hadoop"
os.environ["PATH"] += os.pathsep + "C:\\hadoop\\bin"

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lower, trim, to_date, year, month,
    regexp_replace, count, when, expr
)

# CREATING THE SPARK SESSION

jar_path = "D:/SEMESTER 2/DISS/CA2/"

spark = SparkSession.builder \
    .appName("Explore and Clean Big Data Project Datasets") \
    .config(
        "spark.jars",
        jar_path + "postgresql-42.7.9.jar,"
        + jar_path + "hadoop-azure-3.4.2.jar,"
        + jar_path + "azure-storage-8.6.6.jar,"
        + jar_path + "jetty-util-9.4.53.v20231009.jar,"
        + jar_path + "jetty-util-ajax-9.4.53.v20231009.jar"
    ) \
    .config(
        "spark.driver.extraClassPath",
        jar_path + "*"
    ) \
    .config(
        "spark.executor.extraClassPath",
        jar_path + "*"
    ) \
    .config(
        f"spark.hadoop.fs.azure.account.key.{AZURE_ACCOUNT_NAME}.blob.core.windows.net",
        AZURE_ACCOUNT_KEY
    ) \
    .getOrCreate()



# AZURE BLOB PATHS

raw_base_path = f"wasbs://raw-data@{AZURE_ACCOUNT_NAME}.blob.core.windows.net"
cleaned_base_path = f"wasbs://cleaned-data@{AZURE_ACCOUNT_NAME}.blob.core.windows.net"

weather_path = f"{raw_base_path}/GlobalWeatherRepository.csv"
tourism_path = f"{raw_base_path}/world_tourism_economy_data.csv"
airbnb_path = f"{raw_base_path}/Airbnb_Open_Data.csv"


# READ DATASETS FROM AZURE BLOB STORAGE

weather_df = spark.read.csv(weather_path, header=True, inferSchema=True)
tourism_df = spark.read.csv(tourism_path, header=True, inferSchema=True)

airbnb_df = spark.read.option("header", True) \
    .option("inferSchema", False) \
    .option("multiLine", True) \
    .option("escape", '"') \
    .option("quote", '"') \
    .csv(airbnb_path)

# EXPLORE FUNCTION


def explore_dataset(df, name):
    print("\n" + "=" * 80)
    print(f"DATASET: {name}")
    print("=" * 80)

    print(f"\nRow count: {df.count()}")

    print("\nColumns:")
    print(df.columns)

    print("\nSchema:")
    df.printSchema()

    print("\nSample rows:")
    df.show(5, truncate=False)

    print("\nMissing values:")
    missing_df = df.select([
        count(when(col(f"`{c}`").isNull(), c)).alias(c.replace(".", "_"))
        for c in df.columns
    ])
    missing_df.show(truncate=False)

# EXPLORE RAW DATASETS

explore_dataset(weather_df, "Weather Dataset")
explore_dataset(tourism_df, "Tourism Dataset")
explore_dataset(airbnb_df, "Airbnb Dataset")


# CLEAN WEATHER DATASET

print("\nCleaning Weather Dataset...")

weather_clean = weather_df \
    .withColumnRenamed("location_name", "city") \
    .withColumn("country", lower(trim(col("country")))) \
    .withColumn("city", lower(trim(col("city")))) \
    .withColumn("date", to_date(col("last_updated"))) \
    .withColumn("year", year(col("date"))) \
    .withColumn("month", month(col("date")))

weather_clean = weather_clean.select(
    "country",
    "city",
    "date",
    "year",
    "month",
    "temperature_celsius",
    "humidity",
    "precip_mm",
    "wind_kph",
    "pressure_mb",
    "cloud",
    "condition_text"
)

weather_clean = weather_clean.dropna(subset=[
    "country",
    "city",
    "date",
    "temperature_celsius",
    "humidity",
    "precip_mm"
])

print("Cleaned Weather Rows:", weather_clean.count())
weather_clean.show(5, truncate=False)


# CLEAN TOURISM DATASET

print("\nCleaning Tourism Dataset...")

tourism_clean = tourism_df

for old_col in tourism_clean.columns:
    new_col = old_col.strip().lower().replace(" ", "_").replace("-", "_")
    tourism_clean = tourism_clean.withColumnRenamed(old_col, new_col)

print("Tourism columns after renaming:")
print(tourism_clean.columns)

tourism_clean = tourism_clean.select(
    "country",
    "year",
    "tourism_arrivals",
    "tourism_receipts",
    "tourism_exports",
    "tourism_departures"
)

tourism_clean = tourism_clean \
    .withColumn("country", lower(trim(col("country")))) \
    .withColumn("year", expr("try_cast(year as int)")) \
    .withColumn("tourism_arrivals", expr("try_cast(tourism_arrivals as double)")) \
    .withColumn("tourism_receipts", expr("try_cast(tourism_receipts as double)")) \
    .withColumn("tourism_exports", expr("try_cast(tourism_exports as double)")) \
    .withColumn("tourism_departures", expr("try_cast(tourism_departures as double)"))

tourism_clean = tourism_clean.dropna(subset=[
    "country",
    "year",
    "tourism_arrivals",
    "tourism_receipts"
])

print("Cleaned Tourism Rows:", tourism_clean.count())
tourism_clean.show(5, truncate=False)


# CLEAN AIRBNB DATASET

print("\nCleaning Airbnb Dataset...")

airbnb_clean = airbnb_df

for old_col in airbnb_clean.columns:
    new_col = old_col.strip().lower().replace(" ", "_").replace("-", "_")
    airbnb_clean = airbnb_clean.withColumnRenamed(old_col, new_col)

print("Airbnb columns after renaming:")
print(airbnb_clean.columns)

airbnb_clean = airbnb_clean.withColumn(
    "price",
    regexp_replace(col("price"), "[$,]", "")
)

airbnb_clean = airbnb_clean.select(
    "neighbourhood_group",
    "neighbourhood",
    "lat",
    "long",
    "country",
    "country_code",
    "room_type",
    "price",
    "availability_365",
    "number_of_reviews",
    "reviews_per_month",
    "minimum_nights"
)

airbnb_clean = airbnb_clean \
    .withColumn("neighbourhood_group", lower(trim(col("neighbourhood_group")))) \
    .withColumn("neighbourhood", lower(trim(col("neighbourhood")))) \
    .withColumn("country", lower(trim(col("country")))) \
    .withColumn("price", expr("try_cast(price as double)")) \
    .withColumn("availability_365", expr("try_cast(availability_365 as int)")) \
    .withColumn("number_of_reviews", expr("try_cast(number_of_reviews as int)")) \
    .withColumn("reviews_per_month", expr("try_cast(reviews_per_month as double)")) \
    .withColumn("minimum_nights", expr("try_cast(minimum_nights as int)")) \
    .withColumn("lat", expr("try_cast(lat as double)")) \
    .withColumn("long", expr("try_cast(long as double)"))

airbnb_clean = airbnb_clean.dropna(subset=[
    "price",
    "availability_365",
    "number_of_reviews",
    "reviews_per_month",
    "country"
])

airbnb_clean = airbnb_clean.filter(col("price") > 0)
airbnb_clean = airbnb_clean.filter(col("availability_365") >= 0)

print("Cleaned Airbnb Rows:", airbnb_clean.count())
airbnb_clean.show(5, truncate=False)


# SAVE CLEANED DATASETS TO AZURE BLOB STORAGE

weather_clean_path = f"{cleaned_base_path}/weather_clean"
tourism_clean_path = f"{cleaned_base_path}/tourism_clean"
airbnb_clean_path = f"{cleaned_base_path}/airbnb_clean"

weather_clean.write.mode("overwrite").parquet(weather_clean_path)
tourism_clean.write.mode("overwrite").parquet(tourism_clean_path)
airbnb_clean.write.mode("overwrite").parquet(airbnb_clean_path)


# FINAL SUMMARY

print("\n" + "=" * 80)
print("SUCCESS: DATA EXPLORATION, CLEANING, AND AZURE SAVE COMPLETED")
print("=" * 80)

print("Cleaned Weather Rows:", weather_clean.count())
print("Cleaned Tourism Rows:", tourism_clean.count())
print("Cleaned Airbnb Rows:", airbnb_clean.count())

print("\nCleaned datasets saved to Azure Blob Storage:")
print(weather_clean_path)
print(tourism_clean_path)
print(airbnb_clean_path)

print("\nDay 1 is complete.")
print("Next step: create 03_spark_analysis_write_postgres.py")

spark.stop()