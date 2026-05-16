import os
from dotenv import load_dotenv
import psycopg2
import pandas as pd
import matplotlib.pyplot as plt

# ---------------------------------------
# 1. LOAD DATABASE CONFIG
# ---------------------------------------

load_dotenv()

conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST"),
    port=os.getenv("POSTGRES_PORT"),
    database=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD")
)

print("Connected to PostgreSQL")

# ---------------------------------------
# 2. LOAD TABLES INTO PANDAS
# ---------------------------------------

analysis1 = pd.read_sql("SELECT * FROM analysis_1_weather_tourism_country", conn)
analysis2 = pd.read_sql("SELECT * FROM analysis_2_airbnb_neighbourhood_group", conn)
analysis3 = pd.read_sql("SELECT * FROM analysis_3_airbnb_roomtype_demand", conn)

print("Data loaded into pandas")

# ---------------------------------------
# 3. CHART 1 — TOURISM VS WEATHER
# ---------------------------------------

top_countries = analysis1.sort_values(by="avg_tourism_arrivals", ascending=False).head(10)

plt.figure()
plt.bar(top_countries["country"], top_countries["avg_tourism_arrivals"])
plt.xticks(rotation=45)
plt.title("Top 10 Countries by Tourism Arrivals")
plt.xlabel("Country")
plt.ylabel("Tourism Arrivals")

plt.tight_layout()
plt.savefig("outputs/chart1_tourism.png")
plt.close()

print("Chart 1 saved")

# ---------------------------------------
# 4. CHART 2 — AIRBNB PRICE BY AREA
# ---------------------------------------

plt.figure()
plt.bar(analysis2["neighbourhood_group"], analysis2["avg_airbnb_price"])
plt.xticks(rotation=45)
plt.title("Average Airbnb Price by Neighbourhood Group")
plt.xlabel("Neighbourhood Group")
plt.ylabel("Average Price")

plt.tight_layout()
plt.savefig("outputs/chart2_airbnb_price.png")
plt.close()

print("Chart 2 saved")

# ---------------------------------------
# 5. CHART 3 — ROOM TYPE DEMAND
# ---------------------------------------

pivot = analysis3.pivot(
    index="neighbourhood_group",
    columns="room_type",
    values="avg_number_of_reviews"
)

pivot.plot(kind="bar")

plt.title("Airbnb Demand by Room Type and Area")
plt.xlabel("Neighbourhood Group")
plt.ylabel("Average Reviews")

plt.xticks(rotation=45)
plt.tight_layout()
plt.savefig("outputs/chart3_roomtype_demand.png")
plt.close()

print("Chart 3 saved")

# ---------------------------------------
# 6. CLOSE CONNECTION
# ---------------------------------------

conn.close()

print("All charts created successfully")