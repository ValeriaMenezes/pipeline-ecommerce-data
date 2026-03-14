import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, coalesce

BASE_DIR = "file:///opt/airflow/data"
LANDING_DIR = f"{BASE_DIR}/landing"
#CURATED_DIR = f"{BASE_DIR}/curated"

def create_spark_session():
    return SparkSession.builder \
        .appName("SalesDataETL") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .getOrCreate()


def extract_data(spark):
    print("[1/3] Extracting data from landing zone...")
    
    df_sales = spark.read.json(f"{LANDING_DIR}/sales_*.json")
    df_customers = spark.read.csv(f"{LANDING_DIR}/customers.csv", header=True, inferSchema=True)
    df_products = spark.read.csv(f"{LANDING_DIR}/products.csv", header=True, inferSchema=True)
    print("[1/3] Data extracted successfully.")
    return df_sales, df_customers, df_products


def transform_data(df_sales, df_customers, df_products):
    print("[2/3] Transforming and cleaning data...")

    # remove records with null sales_id
    df_sales_clean = df_sales.filter(col("sale_id").isNotNull())

    # remove records with negative total_amount
    df_sales_clean = df_sales_clean.filter(col("total_amount") > 0)

    # standardize date format
    format1 = to_timestamp(col("sale_date"), "yyyy-MM-dd HH:mm:ss")
    format2 = to_timestamp(col("sale_date"), "dd/MM/yyyy HH:mm")
    df_sales_clean = df_sales_clean.withColumn("sale_date_parsed", coalesce(format1, format2)) \
        .drop("sale_date") \
        .withColumnRenamed("sale_date_parsed", "sale_date")

    df_enriched = df_sales_clean.join(df_customers, on="customer_id", how="left") \
        .join(df_products, on="product_id", how="left")

    return df_enriched

def load_data(df_enriched):
    print("[3/3] Loading transformed data to curated zone...")
    #output_path = f"{CURATED_DIR}/enriched_sales_data.parquet"
    db_url = "jdbc:postgresql://postgres:5432/airflow"

    db_properties = {
        "user": "airflow",
        "password": "airflow",
        "driver": "org.postgresql.Driver"
    }

    df_enriched.write \
    .mode("append") \
    .jdbc(url=db_url, table="sales_enriched", mode="overwrite", properties=db_properties)

    print(f"[3/3] Data loaded successfully to sales_enriched.")

def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        df_sales, df_customers, df_products = extract_data(spark)
        df_enriched = transform_data(df_sales, df_customers, df_products)

        print("[INFO] Sample of enriched data:")
        df_enriched.select("sale_id", "customer_name", "state", "product_name", "category", "total_amount", "sale_date").show(5, truncate=False)

        load_data(df_enriched)
    
    except Exception as e:
        print(f"[ERROR] ETL process failed: {e}")
        raise e
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
