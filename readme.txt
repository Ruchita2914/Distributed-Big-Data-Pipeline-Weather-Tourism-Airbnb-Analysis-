PROJECT TITLE:

A Distributed Big Data Analysis of Weather Impact on Tourism Demand and Airbnb Market

------------------------------------------------------------

PROJECT OVERVIEW:

This project implements an end-to-end big data processing pipeline to analyse 
the relationship between the weather conditions, tourism demand, and the short-term
rental market behaviour that is Airbnb.

The system integrates the multiple large datasets and processes them using
the distributed computing that is Apache Spark, cloud storage that is Azure Blob Storage,
and the relational database systems used is PostgreSQL.

The objective is to extract the meaningful insights into how the environmental
and economic factors influence the tourism and accommodation demand.

------------------------------------------------------------

TECHNOLOGIES USED:

- Python 3.11 --> Core programming language
- Apache Spark (PySpark) --> Distributed data processing
- Java (JDK 8+) --> Required for the Spark execution
- Azure Blob Storage --> Cloud-based data storage (raw + cleaned + processed)
- PostgreSQL --> Structured storage of processed analytical results
- Hadoop Azure Connector --> Make sure about the Spark-Azure integration

------------------------------------------------------------

RESEARCH QUESTIONS:

RQ1:

How do average weather conditions influence tourism demand and tourism revenue over countries?

RQ2:

How do Airbnb prices, availability, and guest engagement differ over neighbourhood groups in the United States short-term rental market?

RQ3:

How do room type and neighbourhood location influence Airbnb rental demand, pricing, and availability?

-------------------------------------------------------------------------------------------
 
TECHNOLOGIES USED:

1. Python 3.11
2. Apache Spark / PySpark
3. Java JDK
4. Azure Blob Storage
5. PostgreSQL
6. pgAdmin
7. Visual Studio Code
8. Hadoop winutils for Windows compatibility
9. PostgreSQL JDBC Driver: postgresql-42.7.9.jar

---------------------------------------------------------------------------------

PYTHON LIBRARIES USED:

1. pyspark --> Used for Distributed data processing
2. pandas --> Used for Data extraction and analysis
3. matplotlib --> Used for Data visualisation
4. psycopg2-binary --> Used for PostgreSQL connectivity
5. python-dotenv --> Used to Secure the configuration management
6. azure-storage-blob --> For the Azure Blob interaction

------------------------------------------------------------

SYSTEM ARCHITECTURE:

Raw Data (Azure Blob Storage)
        ↓
Spark Data Cleaning & Transformation
        ↓
Cleaned Data (Parquet format in Azure)
        ↓
Spark Analytical Processing
        ↓
PostgreSQL (Structured Results Storage)
        ↓
Python (Pandas + Matplotlib)
        ↓
Visual Outputs (Charts)

------------------------------------------------------------

DATASETS USED:

1. Global Weather Dataset
   - Large-scale structured dataset
   - Contains temperature, humidity, precipitation, etc.

2. Tourism and Economic Impact Dataset
   - Country-level tourism arrivals and revenue data

3. Airbnb Open Data Dataset
   - Listing-level data including pricing, availability, reviews

All datasets were stored in Azure Blob Storage and accessed
programmatically using the Spark.

------------------------------------------------------------

AZURE STORAGE STRUCTURE:

Raw datasets were stored in Azure Blob Storage:
1. Airbnb_Open_Data.csv
2. GlobalWeatherRepository.csv
3. world_tourism_economy_data.csv

Cleaned datasets stored as Parquet:
1. weather_clean
2. tourism_clean
3. airbnb_clean

Processed data
1. analysis 1
2. analysis 2
3. analysis 3

------------------------------------------------------------

LOCAL PROJECT STRUCTURE:

CA2/
    .env
    postgresql-42.7.9.jar
    test_azure_blob.py
    test_connection.py
    test_spark.py
    spark_to_postgres.py
    02_explore_clean_data.py
    03_research_analysis.py
    04_followup_visualisation.py
    run_pipeline.bat
    readme.txt

    outputs/
        chart1_tourism.png
        chart2_airbnb_price.png
        chart3_roomtype_demand.png


--------------------------------------------------------------------


SETUP INSTRUCTIONS:

1. Install Python 3.11

Check installation:
python --version

2. Install Java JDK

Check installation:
java -version

3. Install PostgreSQL and pgAdmin

Create or confirm the PostgreSQL database used for the project.

4. Add PostgreSQL JDBC driver

Place the JDBC driver in the project folder:
postgresql-42.7.9.jar

5. Install required Python libraries

Run:
pip install pyspark pandas matplotlib psycopg2-binary python-dotenv azure-storage-blob

6. Configure environment variables in .env

The .env file should contain:
- Azure storage account name
- Azure storage account key
- Azure container name
- PostgreSQL host
- PostgreSQL port
- PostgreSQL database name
- PostgreSQL username
- PostgreSQL password

Do not upload or share the .env file publicly because it contains private credentials.

7. Make sure PostgreSQL is running before executing the pipeline.


------------------------------------------------------------

PROJECT EXECUTION:

Navigate to the project directory:

D:\SEMESTER 2\DISS\CA2

Run the automated pipeline:

run_pipeline.bat

------------------------------------------------------------

PIPELINE EXECUTION DETAILS:

Step 1: Data Exploration and Cleaning

Script:
02_explore_clean_data.py

Purpose:
1. Reads raw datasets from Azure Blob Storage
2. Prints row counts, schemas, columns, sample rows, and missing values
3. Cleans weather, tourism, and Airbnb datasets
4. Standardises country and city fields
5. Converts date fields
6. Removes missing and invalid values
7. Cleans Airbnb price values
8. Saves cleaned datasets as Parquet files in Azure Blob Storage

------------------------------------------------------------

Step 2: Spark Research Analysis

Script:
03_research_analysis.py

Purpose:
1. Reads cleaned Parquet datasets from Azure Blob Storage
2. Performs Spark aggregations and analysis
3. Answers the three research questions
4. Writes final analytical results directly into PostgreSQL

PostgreSQL tables created:
1. analysis_1_weather_tourism_country
2. analysis_2_airbnb_neighbourhood_group
3. analysis_3_airbnb_roomtype_demand

------------------------------------------------------------

Step 3: Follow-up Visualisation

Script:
04_followup_visualisation.py

Purpose:
1. Reads PostgreSQL result tables
2. Uses pandas for follow-up analysis
3. Generates report-ready charts using matplotlib
4. Saves visual outputs in the outputs folder

Generated charts:
1. chart1_tourism.png
2. chart2_airbnb_price.png
3. chart3_roomtype_demand.png

------------------------------------------------------------

PIPELINE AUTOMATION:

A Windows batch file was created to automate the full project pipeline.

Automation file:
run_pipeline.bat

It runs:
1. 02_explore_clean_data.py
2. 03_research_analysis.py
3. 04_followup_visualisation.py

To run the complete pipeline:
run_pipeline.bat

This reduces the manual execution and improves reproducibility.

------------------------------------------------------------

MAIN ANALYTICAL OUTPUTS:

RQ1:
The weather and tourism analysis compares average weather conditions with tourism arrivals and tourism receipts across countries.

RQ2:
The Airbnb neighbourhood analysis compares average price, availability, reviews per month, and listing count across neighbourhood groups.

RQ3:
The Airbnb room type analysis compares pricing, availability, and review-based demand across neighbourhood groups and room types.

-------------------------------------------------------------------------------------------
OUTPUTS:

charts are saved in outputs:

1. chart1_tourism.png
  --> Tourism demand comparison across countries

2. chart2_airbnb_price.png
  --> Airbnb pricing comparison across neighbourhood groups

3. chart3_roomtype_demand.png
  --> Airbnb demand variation by room type and location

------------------------------------------------------------

KEY FEATURES OF THE PROJECT:

1. Fully automated data pipeline (single execution script)
2. Integration of multiple large datasets
3. Use of distributed computing (Apache Spark)
4. Cloud-based storage using Azure Blob Storage
5. Structured output storage using PostgreSQL
6. Follow-up analytical visualisation
7. Reproducible and modular architecture

------------------------------------------------------------

PROJECT VALUE:

This project demonstrates practical implementation of
data engineering and big data analytics concepts, including:

1. Handling large-scale datasets
2. Distributed data processing
3. Cloud storage integration
4. Data pipeline automation
5. Real-world analytical problem solving

------------------------------------------------------------

NOTES:

1. Make sure that the internet connectivity for the Azure Blob access
2. Also make sue about that the PostgreSQL is running before executing pipeline
3. The Spark warnings related to temporary files can be ignored
   as they do not affect execution
4. Spark writes folder-based outputs when using Parquet.
5. PostgreSQL stores final analytical results, not raw datasets.
6. The .env file should not be shared publicly

------------------------------------------------------------

END OF FILE