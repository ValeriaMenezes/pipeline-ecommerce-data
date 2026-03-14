import pytest
from pyspark.sql import SparkSession
from dags.transform_sales_data import transform_data

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("PyTest-PySpark") \
        .master("local[1]") \
        .getOrCreate()

def test_transform_data_remove_invalid_records(spark):
    sales_data = [
        # valid
        ("SALE-001", "CUST-001", "PROD-001", "2026-03-14 10:00:00", 1, 100.0, "Approved"), 
        # (sale_id Nulo)
        (None, "CUST-002", "PROD-002", "2026-03-14 10:00:00", 1, 50.0, "Approved"),       
        # (total_amount Negative)
        ("SALE-003", "CUST-003", "PROD-003", "2026-03-14 10:00:00", 1, -20.0, "Approved") 
    ]

    sales_columns = ["sale_id", "customer_id", "product_id", "sale_date", "quantity", "total_amount", "status"]
    
    df_sales = spark.createDataFrame(sales_data, sales_columns)

    df_customers = spark.createDataFrame(
        [("CUST-001", "Alice", "NY", "2024-01-01")], 
        ["customer_id", "customer_name", "state", "registration_date"]
    )

    df_products = spark.createDataFrame(
        [("PROD-001", "Celular", "Electronics", 100.0)], 
        ["product_id", "product_name", "category", "unit_price"]
    )

    result_df = transform_data(df_sales, df_customers, df_products)

    assert result_df.count() == 1

    valid_record = result_df.collect()[0]
    assert valid_record["sale_id"] == "SALE-001"

    assert valid_record["customer_name"] == "Alice"
