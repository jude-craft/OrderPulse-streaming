"""Schemas for events read from Kafka."""
from pyspark.sql.types import (
    ArrayType, DoubleType, IntegerType, StringType, StructField, StructType,
)

# Streaming jobs need an explicit schema: Spark cannot infer one from a
# stream that has not arrived yet, and inferring would hide schema drift.
ORDER_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("event_time", StringType()),  # ISO 8601 string, converted later
    StructField("customer", StructType([
        StructField("customer_id", StringType()),
        StructField("segment", StringType()),
        StructField("area", StringType()),
    ])),
    StructField("restaurant", StructType([
        StructField("restaurant_id", StringType()),
        StructField("name", StringType()),
        StructField("cuisine", StringType()),
        StructField("area", StringType()),
    ])),
    StructField("items", ArrayType(StructType([
        StructField("item_id", StringType()),
        StructField("name", StringType()),
        StructField("category", StringType()),
        StructField("unit_price", IntegerType()),
        StructField("quantity", IntegerType()),
    ]))),
    StructField("currency", StringType()),
    StructField("subtotal", IntegerType()),
    StructField("delivery_fee", IntegerType()),
    StructField("total_amount", IntegerType()),
    StructField("payment_method", StringType()),
    StructField("platform", StringType()),
    StructField("delivery_distance_km", DoubleType()),
    StructField("estimated_delivery_minutes", IntegerType()),
])