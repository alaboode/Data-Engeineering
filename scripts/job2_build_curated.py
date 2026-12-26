import sys

from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from awsglue.job import Job

from pyspark.sql import functions as F



args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)



BUCKET = "s3://alaboode"

CLEAN_TRIPS = f"{BUCKET}/clean/yellow_tripdata/"
CLEAN_ZONES = f"{BUCKET}/clean/taxi_zones/"
CLEAN_PAYMENT = f"{BUCKET}/clean/payment_lookup/"

FACT_OUTPUT = f"{BUCKET}/curated/fact_taxi_trips/"
DATE_OUTPUT = f"{BUCKET}/curated/dim_date/"
ZONE_OUTPUT = f"{BUCKET}/curated/dim_zone/"
PAYMENT_OUTPUT = f"{BUCKET}/curated/dim_payment/"



print("Reading cleaned datasets...")

trips = spark.read.parquet(CLEAN_TRIPS)

zones = spark.read.parquet(CLEAN_ZONES)

payments = spark.read.parquet(CLEAN_PAYMENT)

print("Clean datasets loaded successfully.")



print("Validating input datasets...")

required_trip_columns = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "total_amount"
]

required_zone_columns = [
    "LocationID",
    "Borough",
    "Zone",
    "service_zone"
]

required_payment_columns = [
    "payment_type",
    "payment_name"
]


missing_trip_columns = [
    col for col in required_trip_columns
    if col not in trips.columns
]

missing_zone_columns = [
    col for col in required_zone_columns
    if col not in zones.columns
]

missing_payment_columns = [
    col for col in required_payment_columns
    if col not in payments.columns
]


if missing_trip_columns:
    raise ValueError(
        f"Missing trip columns: {missing_trip_columns}"
    )

if missing_zone_columns:
    raise ValueError(
        f"Missing zone columns: {missing_zone_columns}"
    )

if missing_payment_columns:
    raise ValueError(
        f"Missing payment columns: {missing_payment_columns}"
    )



trip_count = trips.count()
zone_count = zones.count()
raw_payment_count = payments.count()

print("-------------------------------------")
print(f"Clean trips: {trip_count}")
print(f"Clean zones: {zone_count}")
print(f"Clean payments: {raw_payment_count}")
print("-------------------------------------")


if trip_count == 0:
    raise ValueError("Clean trips dataset is empty.")

if zone_count == 0:
    raise ValueError("Clean zones dataset is empty.")

if raw_payment_count == 0:
    raise ValueError(
        "Payment dataset is empty. Check Job 1 output."
    )



print("Preparing trip data...")

trips = (
    trips
    .withColumn(
        "pickup_date",
        F.to_date("tpep_pickup_datetime")
    )
    .withColumn(
        "date_key",
        F.date_format(
            F.col("tpep_pickup_datetime"),
            "yyyyMMdd"
        ).cast("int")
    )
)



if "trip_duration_min" not in trips.columns:

    trips = trips.withColumn(
        "trip_duration_min",
        F.round(
            (
                F.unix_timestamp(
                    F.col("tpep_dropoff_datetime").cast("string")
                )
                -
                F.unix_timestamp(
                    F.col("tpep_pickup_datetime").cast("string")
                )
            ) / 60.0,
            2
        )
    )



print("Building Date Dimension...")

dim_date = (
    trips
    .select(
        F.col("pickup_date").alias("full_date"),
        F.col("date_key")
    )
    .filter(
        F.col("full_date").isNotNull()
        & F.col("date_key").isNotNull()
    )
    .dropDuplicates(["date_key"])
    .withColumn(
        "year",
        F.year("full_date")
    )
    .withColumn(
        "month",
        F.month("full_date")
    )
    .withColumn(
        "day",
        F.dayofmonth("full_date")
    )
    .withColumn(
        "quarter",
        F.quarter("full_date")
    )
    .withColumn(
        "day_of_week",
        F.dayofweek("full_date")
    )
    .withColumn(
        "day_name",
        F.date_format("full_date", "EEEE")
    )
    .withColumn(
        "is_weekend",
        F.dayofweek("full_date").isin(1, 7)
    )
)



print("Building Zone Dimension...")

dim_zone = (
    zones
    .select(
        F.col("LocationID").cast("int").alias("zone_id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone_name"),
        F.col("service_zone")
    )
    .filter(
        F.col("zone_id").isNotNull()
    )
    .dropDuplicates(["zone_id"])
)



print("Building Payment Dimension...")

dim_payment = (
    payments
    .select(
        F.col("payment_type").cast("int").alias(
            "payment_type_key"
        ),
        F.trim(F.col("payment_name")).alias(
            "payment_name"
        )
    )
    .filter(
        F.col("payment_type_key").isNotNull()
        & F.col("payment_name").isNotNull()
        & (F.col("payment_name") != "")
    )
    .dropDuplicates(["payment_type_key"])
)



print("Building Fact Taxi Trips...")

fact_taxi_trips = (
    trips
    .select(
        F.col("VendorID").alias("vendor_id"),

        F.col("date_key"),

        F.col("pickup_date"),

        F.col("tpep_pickup_datetime").alias(
            "pickup_datetime"
        ),

        F.col("tpep_dropoff_datetime").alias(
            "dropoff_datetime"
        ),

        F.col("PULocationID").alias(
            "pickup_zone_id"
        ),

        F.col("DOLocationID").alias(
            "dropoff_zone_id"
        ),

        F.col("payment_type").alias(
            "payment_type_key"
        ),

        F.col("passenger_count"),

        F.col("trip_distance"),

        F.col("fare_amount"),

        F.col("tip_amount"),

        F.col("total_amount"),

        F.col("trip_duration_min")
    )
)



print("Checking final tables...")

fact_count = fact_taxi_trips.count()

date_count = dim_date.count()

zone_dimension_count = dim_zone.count()

payment_dimension_count = dim_payment.count()


print("=====================================")
print("       CURATED DATA SUMMARY")
print("=====================================")

print(f"Fact Taxi Trips: {fact_count}")

print(f"Date Dimension: {date_count}")

print(f"Zone Dimension: {zone_dimension_count}")

print(f"Payment Dimension: {payment_dimension_count}")

print("=====================================")


if fact_count == 0:
    raise ValueError("Fact table is empty.")

if date_count == 0:
    raise ValueError("Date dimension is empty.")

if zone_dimension_count == 0:
    raise ValueError("Zone dimension is empty.")

if payment_dimension_count == 0:
    raise ValueError(
        "Payment dimension is empty. Check Job 1 payment output."
    )



print("Saving Fact Table...")

fact_taxi_trips.write \
    .mode("overwrite") \
    .parquet(FACT_OUTPUT)



print("Saving Date Dimension...")

dim_date.write \
    .mode("overwrite") \
    .parquet(DATE_OUTPUT)



print("Saving Zone Dimension...")

dim_zone.write \
    .mode("overwrite") \
    .parquet(ZONE_OUTPUT)



print("Saving Payment Dimension...")

dim_payment.write \
    .mode("overwrite") \
    .parquet(PAYMENT_OUTPUT)


print("=====================================")
print("CURATED DATA BUILD COMPLETED")
print("=====================================")

job.commit()
