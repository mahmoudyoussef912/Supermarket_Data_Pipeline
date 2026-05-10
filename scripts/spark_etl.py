from pyspark.sql import SparkSession
from pyspark.sql.functions import col, monotonically_increasing_id, to_date

# Initialize Spark Session for Big Data processing
spark = SparkSession.builder \
    .appName("Supermarket_ETL_Pipeline") \
    .getOrCreate()

# 1. Extraction: Read all raw CSV files from HDFS Landing Zone
input_path = "hdfs://namenode:9000/user/data/landing_zone/*.csv"
df = spark.read.csv(input_path, header=True, inferSchema=True)

# 2. Transformation: Data Cleaning and Schema Mapping
# Mapping original CSV columns to standardized names for the Data Warehouse
clean_df = df.select(
    col("Invoice ID").alias("Invoice_ID"),
    col("Branch"),
    col("City"),
    col("Customer type").alias("Customer_Type"),
    col("Product line").alias("Product_Line"),
    col("Unit price").alias("Unit_Price"),
    col("Quantity"),
    col("Tax 5%").alias("Tax"),
    col("Sales").alias("Total"), 
    to_date(col("Date"), "M/d/yyyy").alias("Date"),
    col("Time"),
    col("Rating")
)

# 3. Dimensional Modeling: Create Star Schema Tables
# Create Dimension Table: Location
dim_location = clean_df.select("Branch", "City").distinct() \
    .withColumn("Location_ID", monotonically_increasing_id())

# Create Dimension Table: Product
dim_product = clean_df.select("Product_Line", "Unit_Price").distinct() \
    .withColumn("Product_ID", monotonically_increasing_id())

# Create Dimension Table: Time
dim_time = clean_df.select("Date", "Time").distinct() \
    .withColumn("Time_ID", monotonically_increasing_id())

# Create Fact Table: Sales (Linking IDs and Metrics)
fact_sales = clean_df.join(dim_location, ["Branch", "City"], "left") \
    .join(dim_product, ["Product_Line", "Unit_Price"], "left") \
    .join(dim_time, ["Date", "Time"], "left") \
    .select(
        "Invoice_ID", "Location_ID", "Product_ID", "Time_ID", 
        "Customer_Type", "Quantity", "Tax", "Total", "Rating"
    )

# 4. Loading: Snowflake Cloud Data Warehouse Configuration
sf_options = {
    "sfURL": "UZAYJHE-ZW79424.snowflakecomputing.com",
    "sfUser": "Mahmoud0Youssef",
    "sfPassword": "Mm01029611430@",
    "sfDatabase": "SUPERMARKET_DWH",
    "sfSchema": "PUBLIC",
    "sfWarehouse": "COMPUTE_WH",
    "db": "SUPERMARKET_DWH",
    "schema": "PUBLIC"
}

# Function to write DataFrames to Snowflake tables
def write_to_snowflake(dataframe, table_name):
    try:
        dataframe.write \
            .format("snowflake") \
            .options(**sf_options) \
            .option("dbtable", table_name) \
            .mode("append") \
            .save()
        print(f"Successfully loaded: {table_name}")
    except Exception as e:
        print(f"Failed to load {table_name}: {str(e)}")

# Execute Load phase for all tables
write_to_snowflake(dim_location, "DIM_LOCATION")
write_to_snowflake(dim_product, "DIM_PRODUCT")
write_to_snowflake(dim_time, "DIM_TIME")
write_to_snowflake(fact_sales, "FACT_SALES")

# Terminate Spark session
spark.stop()