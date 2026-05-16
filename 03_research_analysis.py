import os

os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["hadoop.home.dir"] = "C:\\hadoop"
os.environ["PATH"] += ";C:\\hadoop\\bin"
os.environ["PYSPARK_PYTHON"] = "python"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python"

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, round, col, trim, lower, when

load_dotenv()

AZURE_ACCOUNT_NAME = os.getenv("AZURE_ACCOUNT_NAME")
AZURE_ACCOUNT_KEY = os.getenv("AZURE_ACCOUNT_KEY")

POSTGRES_HOST = os.getenv("POSTGRES_HOST")
POSTGRES_PORT = os.getenv("POSTGRES_PORT")
POSTGRES_DB = os.getenv("POSTGRES_DB")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")

spark = SparkSession.builder \
    .appName("H1 Research Analysis") \
    .config("spark.jars", "postgresql-42.7.9.jar") \
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-azure:3.4.1,com.microsoft.azure:azure-storage:8.6.6"
    ) \
    .getOrCreate()

spark.sparkContext._jsc.hadoopConfiguration().set(
    f"fs.azure.account.key.{AZURE_ACCOUNT_NAME}.blob.core.windows.net",
    AZURE_ACCOUNT_KEY
)

spark.sparkContext.setLogLevel("WARN")

# READ FROM cleaned-data CONTAINER
cleaned_base_path = f"wasbs://cleaned-data@{AZURE_ACCOUNT_NAME}.blob.core.windows.net"

# WRITE PROCESSED ANALYSIS TO processed-data CONTAINER
processed_base_path = f"wasbs://processed-data@{AZURE_ACCOUNT_NAME}.blob.core.windows.net"

weather_df = spark.read.parquet(f"{cleaned_base_path}/weather_clean")
tourism_df = spark.read.parquet(f"{cleaned_base_path}/tourism_clean")
airbnb_df = spark.read.parquet(f"{cleaned_base_path}/airbnb_clean")

print("Datasets loaded from cleaned-data container")

def standardize_country(df):
    return df.withColumn(
        "country",
        when(
            lower(trim(col("country"))).isin(
                "united states", "united states of america", "usa", "us"
            ),
            "united states"
        ).otherwise(lower(trim(col("country"))))
    )

weather_df = standardize_country(weather_df)
tourism_df = standardize_country(tourism_df)
airbnb_df = standardize_country(airbnb_df)

airbnb_df = airbnb_df.withColumn(
    "neighbourhood_group",
    when(lower(trim(col("neighbourhood_group"))).isin("manhatan"), "manhattan")
    .when(lower(trim(col("neighbourhood_group"))).isin("brookln"), "brooklyn")
    .otherwise(lower(trim(col("neighbourhood_group"))))
)

airbnb_df = airbnb_df.filter(col("neighbourhood_group").isNotNull())

jdbc_url = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

properties = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver"
}

def save_to_postgres(df, table):
    df.write.jdbc(
        url=jdbc_url,
        table=table,
        mode="overwrite",
        properties=properties
    )
    print(f"Saved PostgreSQL table: {table}")

def save_to_processed_blob(df, folder_name):
    path = f"{processed_base_path}/{folder_name}"
    df.write.mode("overwrite").parquet(path)
    print(f"Saved processed data to Azure: {path}")


# ANALYSIS 1
print("\nAnalysis 1: Weather and tourism demand across countries")

weather_country = weather_df.groupBy("country").agg(
    round(avg("temperature_celsius"), 2).alias("avg_temperature"),
    round(avg("humidity"), 2).alias("avg_humidity"),
    round(avg("precip_mm"), 2).alias("avg_precipitation")
)

tourism_country = tourism_df.groupBy("country").agg(
    round(avg("tourism_arrivals"), 2).alias("avg_tourism_arrivals"),
    round(avg("tourism_receipts"), 2).alias("avg_tourism_revenue")
)

analysis_1 = weather_country.join(
    tourism_country,
    on="country",
    how="inner"
).orderBy(col("avg_tourism_arrivals").desc())

analysis_1.show(20, truncate=False)
print("Analysis 1 rows:", analysis_1.count())

save_to_postgres(analysis_1, "analysis_1_weather_tourism_country")
save_to_processed_blob(analysis_1, "analysis_1_weather_tourism_country")


# ANALYSIS 2
print("\nAnalysis 2: Airbnb pricing and availability by neighbourhood group")

airbnb_us = airbnb_df.filter(col("country") == "united states")

analysis_2 = airbnb_us.groupBy("neighbourhood_group").agg(
    round(avg("price"), 2).alias("avg_airbnb_price"),
    round(avg("availability_365"), 2).alias("avg_availability"),
    round(avg("reviews_per_month"), 2).alias("avg_reviews_per_month"),
    count("*").alias("listing_count")
).orderBy(col("listing_count").desc())

analysis_2.show(20, truncate=False)
print("Analysis 2 rows:", analysis_2.count())

save_to_postgres(analysis_2, "analysis_2_airbnb_neighbourhood_group")
save_to_processed_blob(analysis_2, "analysis_2_airbnb_neighbourhood_group")


# ANALYSIS 3
print("\nAnalysis 3: Airbnb demand by neighbourhood group and room type")

analysis_3 = airbnb_us.groupBy("neighbourhood_group", "room_type").agg(
    round(avg("price"), 2).alias("avg_airbnb_price"),
    round(avg("availability_365"), 2).alias("avg_availability"),
    round(avg("reviews_per_month"), 2).alias("avg_reviews_per_month"),
    round(avg("number_of_reviews"), 2).alias("avg_number_of_reviews"),
    count("*").alias("listing_count")
).orderBy(col("listing_count").desc())

analysis_3.show(30, truncate=False)
print("Analysis 3 rows:", analysis_3.count())

save_to_postgres(analysis_3, "analysis_3_airbnb_roomtype_demand")
save_to_processed_blob(analysis_3, "analysis_3_airbnb_roomtype_demand")

print("\nAll analyses completed successfully")
spark.stop()