import sys

from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from awsglue.job import Job

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)


args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)



BUCKET = "s3://alaboode"

RAW_TRIPS = f"{BUCKET}/raw_yellow_tripdata/"
RAW_ZONES = f"{BUCKET}/raw_taxi_zones/"
RAW_PAYMENT = f"{BUCKET}/raw_payment_lookup/"

CLEAN_TRIPS = f"{BUCKET}/clean/yellow_tripdata/"
CLEAN_ZONES = f"{BUCKET}/clean/taxi_zones/"
CLEAN_PAYMENT = f"{BUCKET}/clean/payment_lookup/"

BAD_ROWS_OUT = f"{BUCKET}/bad_rows/yellow_tripdata/"



print("Reading raw taxi data...")

trips = spark.read.parquet(RAW_TRIPS)

zones = (
    spark.read
    .option("header", "true")
    .csv(RAW_ZONES)
)



print("Reading payment lookup TXT files...")

payment_schema = StructType([
    StructField("payment_type", StringType(), True),
    StructField("payment_name", StringType(), True)
])

payment_lines = (
    spark.read
    .option("recursiveFileLookup", "true")
    .text(RAW_PAYMENT)
    .filter(F.trim(F.col("value")) != "")
)

raw_payment_count = payment_lines.count()

print(f"Raw payment lines: {raw_payment_count}")

# Parse each JSON line
payment_parsed = (
    payment_lines
    .withColumn(
        "payment",
        F.from_json(
            F.col("value"),
            payment_schema
        )
    )
)

payments = (
    payment_parsed
    .filter(F.col("payment").isNotNull())
    .select("payment.*")
)

parsed_payment_count = payments.count()

print(f"Successfully parsed payment rows: {parsed_payment_count}")

if parsed_payment_count == 0:
    payment_lines.show(20, truncate=False)
    raise ValueError(
        "No valid payment JSON records found in raw_payment_lookup."
    )

payments.show(truncate=False)

print("All raw datasets loaded successfully.")



trips = (
    trips
    .withColumn("VendorID", F.col("VendorID").cast("int"))
    .withColumn("PULocationID", F.col("PULocationID").cast("int"))
    .withColumn("DOLocationID", F.col("DOLocationID").cast("int"))
    .withColumn("payment_type", F.col("payment_type").cast("int"))
    .withColumn("passenger_count", F.col("passenger_count").cast("int"))
    .withColumn("trip_distance", F.col("trip_distance").cast("double"))
    .withColumn("fare_amount", F.col("fare_amount").cast("double"))
    .withColumn("tip_amount", F.col("tip_amount").cast("double"))
    .withColumn("total_amount", F.col("total_amount").cast("double"))
)



zones_clean = (
    zones
    .withColumn(
        "LocationID",
        F.col("LocationID").cast("int")
    )
    .withColumn(
        "Borough",
        F.when(
            F.col("Borough").isNull()
            | (F.trim(F.col("Borough")) == ""),
            "Unknown"
        ).otherwise(F.trim(F.col("Borough")))
    )
    .withColumn(
        "Zone",
        F.when(
            F.col("Zone").isNull()
            | (F.trim(F.col("Zone")) == ""),
            "Unknown"
        ).otherwise(F.trim(F.col("Zone")))
    )
    .withColumn(
        "service_zone",
        F.when(
            F.col("service_zone").isNull()
            | (F.trim(F.col("service_zone")) == ""),
            "Unknown"
        ).otherwise(F.trim(F.col("service_zone")))
    )
    .filter(F.col("LocationID").isNotNull())
    .dropDuplicates(["LocationID"])
)



payments_clean = (
    payments
    .withColumn(
        "payment_type",
        F.col("payment_type").cast("int")
    )
    .withColumn(
        "payment_name",
        F.trim(F.col("payment_name"))
    )
    .filter(
        F.col("payment_type").isNotNull()
        & F.col("payment_name").isNotNull()
        & (F.col("payment_name") != "")
    )
    .dropDuplicates(["payment_type"])
)

payment_count = payments_clean.count()

print(f"Clean payment records: {payment_count}")

if payment_count == 0:
    raise ValueError("Payment lookup contains no valid records.")



valid_zones = zones_clean.select(
    "LocationID"
).distinct()

trips = (
    trips
    .join(
        valid_zones.withColumnRenamed(
            "LocationID",
            "pu_valid"
        ),
        trips["PULocationID"] == F.col("pu_valid"),
        "left"
    )
    .join(
        valid_zones.withColumnRenamed(
            "LocationID",
            "do_valid"
        ),
        trips["DOLocationID"] == F.col("do_valid"),
        "left"
    )
)



dup_key = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "total_amount"
]

w = Window.partitionBy(
    *dup_key
).orderBy(
    F.col("trip_distance").desc_nulls_last()
)

trips = trips.withColumn(
    "dup_rank",
    F.row_number().over(w)
)




r1_required = (
    F.col("tpep_pickup_datetime").isNotNull()
    & F.col("tpep_dropoff_datetime").isNotNull()
    & F.col("PULocationID").isNotNull()
    & F.col("DOLocationID").isNotNull()
)



r2_dates = (
    F.col("tpep_dropoff_datetime")
    > F.col("tpep_pickup_datetime")
)



r3_passengers = (
    F.col("passenger_count").between(1, 6)
)



r4_distance = (
    (F.col("trip_distance") > 0)
    & (F.col("trip_distance") <= 200)
)



r5_amounts = (
    F.col("fare_amount").isNotNull()
    & F.col("tip_amount").isNotNull()
    & F.col("total_amount").isNotNull()
    & (F.col("fare_amount") >= 0)
    & (F.col("tip_amount") >= 0)
    & (F.col("total_amount") > 0)
)



r6_zones = (
    F.col("pu_valid").isNotNull()
    & F.col("do_valid").isNotNull()
)


# Rule 7: Unique trips

r7_unique = (
    F.col("dup_rank") == 1
)


# Rule 8: Valid payment types

r8_payment = (
    F.col("payment_type").isin(1, 2, 3, 4, 5, 6)
)



reject_reason = (
    F.when(
        ~r1_required,
        "R1_missing_required"
    )
    .when(
        ~r2_dates,
        "R2_invalid_dates"
    )
    .when(
        ~r3_passengers
        | F.col("passenger_count").isNull(),
        "R3_invalid_passengers"
    )
    .when(
        ~r4_distance
        | F.col("trip_distance").isNull(),
        "R4_invalid_distance"
    )
    .when(
        ~r5_amounts,
        "R5_invalid_amounts"
    )
    .when(
        ~r6_zones,
        "R6_invalid_zone_id"
    )
    .when(
        ~r7_unique,
        "R7_duplicate_trip"
    )
    .when(
        ~r8_payment
        | F.col("payment_type").isNull(),
        "R8_invalid_payment_type"
    )
    .otherwise(None)
)



checked = (
    trips
    .withColumn(
        "reject_reason",
        reject_reason
    )
    .drop(
        "pu_valid",
        "do_valid",
        "dup_rank"
    )
)

total_rows = checked.count()

bad_df = checked.filter(
    F.col("reject_reason").isNotNull()
)

good_df = (
    checked
    .filter(F.col("reject_reason").isNull())
    .drop("reject_reason")
)


good_df = (
    good_df

    .withColumn(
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

    .withColumn(
        "pickup_date",
        F.to_date("tpep_pickup_datetime")
    )

    .withColumn(
        "pickup_year",
        F.year("tpep_pickup_datetime")
    )

    .withColumn(
        "pickup_month",
        F.month("tpep_pickup_datetime")
    )

    .withColumn(
        "pickup_hour",
        F.hour("tpep_pickup_datetime")
    )

    .withColumn(
        "pickup_day_of_week",
        F.dayofweek("tpep_pickup_datetime")
    )

    .withColumn(
        "speed_mph",
        F.when(
            F.col("trip_duration_min") > 0,
            F.round(
                F.col("trip_distance")
                / (F.col("trip_duration_min") / 60.0),
                2
            )
        ).otherwise(None)
    )

    .withColumn(
        "cost_per_mile",
        F.when(
            F.col("trip_distance") > 0,
            F.round(
                F.col("total_amount")
                / F.col("trip_distance"),
                2
            )
        ).otherwise(None)
    )
)



good_count = good_df.count()
bad_count = bad_df.count()

print("======================================")
print("          DATA QUALITY SUMMARY")
print("======================================")

print(f"Total input rows: {total_rows}")
print(f"Clean rows:       {good_count}")
print(f"Bad rows:         {bad_count}")

print("--------------------------------------")

print("Rejected Rows by Rule:")

for row in (
    bad_df
    .groupBy("reject_reason")
    .count()
    .orderBy("reject_reason")
    .collect()
):
    print(
        f"{row['reject_reason']}: {row['count']}"
    )

print("======================================")



print("Saving cleaned trip data...")

good_df.write.mode(
    "overwrite"
).parquet(CLEAN_TRIPS)



print("Saving rejected rows...")

bad_df.write.mode(
    "overwrite"
).parquet(BAD_ROWS_OUT)



print("Saving cleaned taxi zones...")

zones_clean.write.mode(
    "overwrite"
).parquet(CLEAN_ZONES)



print("Saving cleaned payment lookup...")

payments_clean.write.mode(
    "overwrite"
).parquet(CLEAN_PAYMENT)



print("======================================")
print("DATA CLEANING COMPLETED")
print("======================================")

job.commit()
