
from pyspark import pipelines as dp
from pyspark.sql import functions as F

SOURCE_PATH = "/Volumes/logistics/logistics_schema/landing/"

def read_csv(file_name):
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )

def add_bronze_metadata(df):
    return (
        df
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn(
            "source_file_name",
            F.element_at(F.split(F.col("_metadata.file_path"), "/"), -1)
        )
    )

@dp.table(name="bronze_drivers")
def bronze_drivers():
    return add_bronze_metadata(read_csv("drivers.csv"))

@dp.table(name="bronze_vehicles")
def bronze_vehicles():
    return add_bronze_metadata(read_csv("vehicles.csv"))

@dp.table(name="bronze_routes")
def bronze_routes():
    return add_bronze_metadata(read_csv("routes.csv"))

@dp.table(name="bronze_deliveries")
def bronze_deliveries():
    return add_bronze_metadata(read_csv("deliveries.csv"))



# SILVER LAYER - HELPER FUNCTIONS

from pyspark.sql import Window


# 1. Clean text columns
def clean_text(df, columns):
    for column in columns:
        df = df.withColumn(
            column,
            F.trim(F.col(column))
        )
    return df


# 2. Safe date conversion
def to_date_safe(df, column):
    return df.withColumn(
        column,
        F.expr(f"try_cast(`{column}` AS DATE)")
    )


# 3. Safe timestamp conversion
def to_timestamp_safe(df, column):
    return df.withColumn(
        column,
        F.expr(f"try_cast(`{column}` AS TIMESTAMP)")
    )


# 4. Safe number conversion
def to_number_safe(df, column, data_type="DOUBLE"):
    return df.withColumn(
        column,
        F.expr(f"try_cast(`{column}` AS {data_type})")
    )


# 5. Add validation status and reasons
def add_validation(df, rules):

    reason_columns = [
        F.when(condition, F.lit(reason))
        for condition, reason in rules
    ]

    df = df.withColumn(
        "validation_reason",
        F.concat_ws(";", *reason_columns)
    )

    df = df.withColumn(
        "record_status",
        F.when(
            F.col("validation_reason") == "",
            "VALID"
        ).otherwise("REJECTED")
    )

    return df


# 6. Detect duplicate business keys
def add_duplicate_rule(df, key_column):

    window_spec = Window.partitionBy(key_column)

    return df.withColumn(
        "duplicate_count",
        F.count("*").over(window_spec)
    )


# 7. Add rejection timestamp
def add_rejection_metadata(df):

    return df.withColumn(
        "rejected_timestamp",
        F.current_timestamp()
    )



# ==========================================
# SILVER LAYER - DRIVERS
# ==========================================

@dp.materialized_view(name="silver_drivers_validated")
def silver_drivers_validated():

    df = dp.read("bronze_drivers")

    # Standardize text columns
    df = clean_text(
        df,
        ["driver_id", "driver_name", "hub_id", "hub_name",
         "experience_years", "hire_date", "driver_status"]
    )

    # Title case names and hub names
    df = df.withColumn(
        "driver_name",
        F.initcap("driver_name")
    )

    df = df.withColumn(
        "hub_name",
        F.initcap("hub_name")
    )

    # Standardize driver status
    df = df.withColumn(
        "driver_status",
        F.upper("driver_status")
    )

    # Convert data types safely
    df = to_number_safe(df, "experience_years", "INT")
    df = to_date_safe(df, "hire_date")

    # Detect duplicate driver IDs
    df = add_duplicate_rule(df, "driver_id")

    # Validation rules
    rules = [
        (F.col("driver_id").isNull() | (F.col("driver_id") == ""),
         "MISSING_DRIVER_ID"),

        (F.col("driver_name").isNull() | (F.col("driver_name") == ""),
         "MISSING_DRIVER_NAME"),

        (F.col("hub_id").isNull() | (F.col("hub_id") == ""),
         "MISSING_HUB_ID"),

        (
            F.col("experience_years").isNull() |
            (F.col("experience_years") < 0) |
            (F.col("experience_years") > 50),
            "INVALID_EXPERIENCE"
        ),

        (
            F.col("hire_date").isNull() |
            (F.col("hire_date") > F.current_date()),
            "INVALID_HIRE_DATE"
        ),

        (
            ~F.col("driver_status").isin(
                "ACTIVE", "ON_LEAVE", "INACTIVE"
            ) | F.col("driver_status").isNull(),
            "INVALID_DRIVER_STATUS"
        ),

        (
            F.col("duplicate_count") > 1,
            "DUPLICATE_DRIVER_ID"
        )
    ]

    df = add_validation(df, rules)

    return df


# Valid driver records
@dp.materialized_view(name="silver_drivers")
def silver_drivers():

    df = dp.read("silver_drivers_validated")

    return df.filter(
        F.col("record_status") == "VALID"
    )


# Rejected driver records
@dp.materialized_view(name="silver_drivers_rejected")
def silver_drivers_rejected():

    df = dp.read("silver_drivers_validated")

    df = df.filter(
        F.col("record_status") == "REJECTED"
    )

    return add_rejection_metadata(df)



# ==========================================
# SILVER LAYER - VEHICLES
# ==========================================

@dp.materialized_view(name="silver_vehicles_validated")
def silver_vehicles_validated():

    df = dp.read("bronze_vehicles")

    # Standardize text columns
    df = clean_text(
        df,
        [
            "vehicle_id",
            "registration_number",
            "vehicle_type",
            "hub_id",
            "hub_name",
            "capacity_kg",
            "purchase_date",
            "vehicle_status"
        ]
    )

    # Standardize uppercase columns
    df = df.withColumn(
        "registration_number",
        F.upper("registration_number")
    )

    df = df.withColumn(
        "vehicle_type",
        F.upper("vehicle_type")
    )

    df = df.withColumn(
        "vehicle_status",
        F.upper("vehicle_status")
    )

    # Title case hub name
    df = df.withColumn(
        "hub_name",
        F.initcap("hub_name")
    )

    # Convert data types safely
    df = to_number_safe(df, "capacity_kg", "DOUBLE")
    df = to_date_safe(df, "purchase_date")

    # Detect duplicate vehicle IDs
    df = add_duplicate_rule(df, "vehicle_id")

    # Validation rules
    rules = [

        (
            F.col("vehicle_id").isNull() |
            (F.col("vehicle_id") == ""),
            "MISSING_VEHICLE_ID"
        ),

        (
            F.col("registration_number").isNull() |
            (F.col("registration_number") == ""),
            "MISSING_REGISTRATION"
        ),

        (
            F.col("hub_id").isNull() |
            (F.col("hub_id") == ""),
            "MISSING_HUB_ID"
        ),

        (
            ~F.col("vehicle_type").isin("BIKE", "VAN", "TRUCK") |
            F.col("vehicle_type").isNull(),
            "INVALID_VEHICLE_TYPE"
        ),

        (
            F.col("capacity_kg").isNull() |
            (F.col("capacity_kg") <= 0),
            "INVALID_CAPACITY"
        ),

        (
            F.col("purchase_date").isNull() |
            (F.col("purchase_date") > F.current_date()),
            "INVALID_PURCHASE_DATE"
        ),

        (
            ~F.col("vehicle_status").isin(
                "ACTIVE", "MAINTENANCE", "RETIRED"
            ) | F.col("vehicle_status").isNull(),
            "INVALID_VEHICLE_STATUS"
        ),

        (
            F.col("duplicate_count") > 1,
            "DUPLICATE_VEHICLE_ID"
        )
    ]

    df = add_validation(df, rules)

    return df


# Valid vehicle records
@dp.materialized_view(name="silver_vehicles")
def silver_vehicles():

    df = dp.read("silver_vehicles_validated")

    return df.filter(
        F.col("record_status") == "VALID"
    )


# Rejected vehicle records
@dp.materialized_view(name="silver_vehicles_rejected")
def silver_vehicles_rejected():

    df = dp.read("silver_vehicles_validated")

    df = df.filter(
        F.col("record_status") == "REJECTED"
    )

    return add_rejection_metadata(df)



# ==========================================
# SILVER LAYER - ROUTES
# ==========================================

@dp.materialized_view(name="silver_routes_validated")
def silver_routes_validated():

    df = dp.read("bronze_routes")

    # Standardize text columns
    df = clean_text(
        df,
        [
            "route_id",
            "origin_hub_id",
            "origin_hub_name",
            "destination_city",
            "distance_km",
            "route_type",
            "standard_hours"
        ]
    )

    # Standardize names
    df = df.withColumn(
        "origin_hub_name",
        F.initcap("origin_hub_name")
    )

    df = df.withColumn(
        "destination_city",
        F.initcap("destination_city")
    )

    # Standardize route type
    df = df.withColumn(
        "route_type",
        F.upper("route_type")
    )

    # Convert numeric columns
    df = to_number_safe(df, "distance_km", "DOUBLE")
    df = to_number_safe(df, "standard_hours", "DOUBLE")

    # Detect duplicate route IDs
    df = add_duplicate_rule(df, "route_id")

    # Validation rules
    rules = [

        (
            F.col("route_id").isNull() |
            (F.col("route_id") == ""),
            "MISSING_ROUTE_ID"
        ),

        (
            F.col("origin_hub_id").isNull() |
            (F.col("origin_hub_id") == ""),
            "MISSING_HUB_ID"
        ),

        (
            F.col("destination_city").isNull() |
            (F.col("destination_city") == ""),
            "MISSING_DESTINATION"
        ),

        (
            F.col("distance_km").isNull() |
            (F.col("distance_km") <= 0),
            "INVALID_DISTANCE"
        ),

        (
            ~F.col("route_type").isin("CITY", "INTERCITY") |
            F.col("route_type").isNull(),
            "INVALID_ROUTE_TYPE"
        ),

        (
            F.col("standard_hours").isNull() |
            (F.col("standard_hours") <= 0),
            "INVALID_STANDARD_HOURS"
        ),

        (
            F.col("duplicate_count") > 1,
            "DUPLICATE_ROUTE_ID"
        )
    ]

    df = add_validation(df, rules)

    return df


# Valid route records
@dp.materialized_view(name="silver_routes")
def silver_routes():

    df = dp.read("silver_routes_validated")

    return df.filter(
        F.col("record_status") == "VALID"
    )


# Rejected route records
@dp.materialized_view(name="silver_routes_rejected")
def silver_routes_rejected():

    df = dp.read("silver_routes_validated")

    df = df.filter(
        F.col("record_status") == "REJECTED"
    )

    return add_rejection_metadata(df)



# ==========================================
# SILVER LAYER - DELIVERIES
# ==========================================

@dp.materialized_view(name="silver_deliveries_validated")
def silver_deliveries_validated():

    df = dp.read("bronze_deliveries")

    # Clean text columns
    df = clean_text(
        df,
        [
            "delivery_id",
            "route_id",
            "driver_id",
            "vehicle_id",
            "dispatch_time",
            "promised_delivery_time",
            "actual_delivery_time",
            "package_weight_kg",
            "delivery_status",
            "delay_reason"
        ]
    )

    # Standardize uppercase columns
    df = df.withColumn(
        "delivery_status",
        F.upper("delivery_status")
    )

    df = df.withColumn(
        "delay_reason",
        F.upper("delay_reason")
    )

    # Safe timestamp conversion
    df = to_timestamp_safe(df, "dispatch_time")
    df = to_timestamp_safe(df, "promised_delivery_time")
    df = to_timestamp_safe(df, "actual_delivery_time")

    # Safe numeric conversion
    df = to_number_safe(df, "package_weight_kg", "DOUBLE")

    # Detect duplicate delivery IDs
    df = add_duplicate_rule(df, "delivery_id")

    # Validation rules
    rules = [

        (
            F.col("delivery_id").isNull() |
            (F.col("delivery_id") == ""),
            "MISSING_DELIVERY_ID"
        ),

        (
            F.col("route_id").isNull() |
            (F.col("route_id") == ""),
            "MISSING_ROUTE_ID"
        ),

        (
            F.col("driver_id").isNull() |
            (F.col("driver_id") == ""),
            "MISSING_DRIVER_ID"
        ),

        (
            F.col("vehicle_id").isNull() |
            (F.col("vehicle_id") == ""),
            "MISSING_VEHICLE_ID"
        ),

        (
            F.col("dispatch_time").isNull(),
            "INVALID_DISPATCH_TIME"
        ),

        (
            F.col("promised_delivery_time").isNull() |
            F.col("dispatch_time").isNull() |
            (F.col("promised_delivery_time") <= F.col("dispatch_time")),
            "INVALID_PROMISED_TIME"
        ),

        (
            F.col("package_weight_kg").isNull() |
            (F.col("package_weight_kg") <= 0),
            "INVALID_PACKAGE_WEIGHT"
        ),

        (
            F.col("delivery_status").isNull() |
            (~F.col("delivery_status").isin(
                "DELIVERED", "FAILED", "IN_TRANSIT"
            )),
            "INVALID_DELIVERY_STATUS"
        ),

        (
            (
                (F.col("delivery_status") == "DELIVERED") &
                (
                    F.col("actual_delivery_time").isNull() |
                    F.col("dispatch_time").isNull() |
                    (F.col("actual_delivery_time") <= F.col("dispatch_time"))
                )
            ) |
            (
                F.col("delivery_status").isin("FAILED", "IN_TRANSIT") &
                F.col("actual_delivery_time").isNotNull()
            ),
            "DELIVERY_STATUS_MISMATCH"
        ),

        (
            F.col("delay_reason").isNotNull() &
            (F.col("delay_reason") != "") &
            (~F.col("delay_reason").isin(
                "TRAFFIC",
                "WEATHER",
                "VEHICLE_BREAKDOWN",
                "CUSTOMER_UNAVAILABLE",
                "ADDRESS_ISSUE"
            )),
            "INVALID_DELAY_REASON"
        ),

        (
            F.col("duplicate_count") > 1,
            "DUPLICATE_DELIVERY_ID"
        )
    ]

    df = add_validation(df, rules)

    return df


# Valid delivery records
@dp.materialized_view(name="silver_deliveries")
def silver_deliveries():

    df = dp.read("silver_deliveries_validated")

    return df.filter(
        F.col("record_status") == "VALID"
    )


# Rejected delivery records
@dp.materialized_view(name="silver_deliveries_rejected")
def silver_deliveries_rejected():

    df = dp.read("silver_deliveries_validated")

    df = df.filter(
        F.col("record_status") == "REJECTED"
    )

    return add_rejection_metadata(df)



# ==========================================
# GOLD LAYER - DELIVERY PERFORMANCE
# ==========================================

@dp.materialized_view(name="gold_delivery_performance")
def gold_delivery_performance():

    # Read validated Silver tables
    deliveries = dp.read("silver_deliveries")
    routes = dp.read("silver_routes")

    # Add delivery metrics
    deliveries = (
        deliveries
        .withColumn(
            "dispatch_date",
            F.to_date("dispatch_time")
        )
        .withColumn(
            "is_on_time",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") <= F.col("promised_delivery_time"))
        )
        .withColumn(
            "is_late",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") > F.col("promised_delivery_time"))
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late"),
                (
                    F.col("actual_delivery_time").cast("long") -
                    F.col("promised_delivery_time").cast("long")
                ) / 60
            ).otherwise(0)
        )
    )

    # Join routes to get hub and route information
    route_data = routes.select(
        "route_id",
        "origin_hub_id",
        "origin_hub_name",
        "route_type"
    )

    df = deliveries.join(
        route_data,
        on="route_id",
        how="left"
    )

    # Unknown values for missing route matches
    df = (
        df
        .withColumn(
            "origin_hub_id",
            F.coalesce(F.col("origin_hub_id"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "origin_hub_name",
            F.coalesce(F.col("origin_hub_name"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "route_type",
            F.coalesce(F.col("route_type"), F.lit("UNKNOWN"))
        )
    )

    # Group and calculate performance metrics
    result = df.groupBy(
        "dispatch_date",
        "origin_hub_id",
        "origin_hub_name",
        "route_type"
    ).agg(

        F.count("*").alias("total_deliveries"),

        F.sum(
            F.when(F.col("delivery_status") == "DELIVERED", 1).otherwise(0)
        ).alias("delivered_deliveries"),

        F.sum(
            F.when(F.col("is_on_time"), 1).otherwise(0)
        ).alias("on_time_deliveries"),

        F.sum(
            F.when(F.col("is_late"), 1).otherwise(0)
        ).alias("late_deliveries"),

        F.sum(
            F.when(F.col("delivery_status") == "FAILED", 1).otherwise(0)
        ).alias("failed_deliveries"),

        F.sum(
            F.when(F.col("delivery_status") == "IN_TRANSIT", 1).otherwise(0)
        ).alias("in_transit_deliveries"),

        F.sum("delay_minutes").alias("total_delay_minutes"),

        F.sum(
            F.when(
                F.col("is_late") & (F.col("delay_reason") == "TRAFFIC"), 1
            ).otherwise(0)
        ).alias("delayed_by_traffic"),

        F.sum(
            F.when(
                F.col("is_late") & (F.col("delay_reason") == "WEATHER"), 1
            ).otherwise(0)
        ).alias("delayed_by_weather"),

        F.sum(
            F.when(
                F.col("is_late") &
                (F.col("delay_reason") == "VEHICLE_BREAKDOWN"), 1
            ).otherwise(0)
        ).alias("delayed_by_breakdown"),

        F.sum(
            F.when(
                F.col("is_late") &
                (F.col("delay_reason") == "CUSTOMER_UNAVAILABLE"), 1
            ).otherwise(0)
        ).alias("delayed_by_customer"),

        F.sum(
            F.when(
                F.col("is_late") &
                (F.col("delay_reason") == "ADDRESS_ISSUE"), 1
            ).otherwise(0)
        ).alias("delayed_by_address")
    )

    # Calculate percentages and averages
    result = (
        result
        .withColumn(
            "on_time_rate_percentage",
            F.when(
                F.col("delivered_deliveries") > 0,
                F.col("on_time_deliveries") /
                F.col("delivered_deliveries") * 100
            ).otherwise(0)
        )
        .withColumn(
            "avg_delay_minutes",
            F.when(
                F.col("late_deliveries") > 0,
                F.col("total_delay_minutes") /
                F.col("late_deliveries")
            ).otherwise(0)
        )
    )

    return result



# ==========================================
# GOLD LAYER - ROUTE PERFORMANCE
# ==========================================

@dp.materialized_view(name="gold_route_performance")
def gold_route_performance():

    # Read Silver tables
    deliveries = dp.read("silver_deliveries")
    routes = dp.read("silver_routes")

    # Add delivery metrics
    deliveries = (
        deliveries
        .withColumn(
            "is_on_time",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") <= F.col("promised_delivery_time"))
        )
        .withColumn(
            "is_late",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") > F.col("promised_delivery_time"))
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late"),
                (
                    F.col("actual_delivery_time").cast("long") -
                    F.col("promised_delivery_time").cast("long")
                ) / 60
            ).otherwise(0)
        )
        .withColumn(
            "transit_minutes",
            F.when(
                F.col("actual_delivery_time").isNotNull(),
                (
                    F.col("actual_delivery_time").cast("long") -
                    F.col("dispatch_time").cast("long")
                ) / 60
            ).otherwise(0)
        )
    )

    # Join route information
    route_data = routes.select(
        "route_id",
        "origin_hub_id",
        "origin_hub_name",
        "destination_city",
        "route_type",
        "distance_km"
    )

    df = deliveries.join(
        route_data,
        on="route_id",
        how="left"
    )

    # Replace missing route information
    df = (
        df
        .withColumn(
            "origin_hub_id",
            F.coalesce(F.col("origin_hub_id"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "origin_hub_name",
            F.coalesce(F.col("origin_hub_name"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "destination_city",
            F.coalesce(F.col("destination_city"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "route_type",
            F.coalesce(F.col("route_type"), F.lit("UNKNOWN"))
        )
    )

    # Group by route
    result = df.groupBy(
        "route_id",
        "origin_hub_id",
        "origin_hub_name",
        "destination_city",
        "route_type",
        "distance_km"
    ).agg(

        F.count("*").alias("total_deliveries"),

        F.sum(
            F.when(F.col("delivery_status") == "DELIVERED", 1).otherwise(0)
        ).alias("delivered_deliveries"),

        F.sum(
            F.when(F.col("is_on_time"), 1).otherwise(0)
        ).alias("on_time_deliveries"),

        F.sum(
            F.when(F.col("is_late"), 1).otherwise(0)
        ).alias("late_deliveries"),

        F.sum(
            F.when(F.col("delivery_status") == "FAILED", 1).otherwise(0)
        ).alias("failed_deliveries"),

        F.sum("delay_minutes").alias("total_delay_minutes"),

        F.sum("transit_minutes").alias("total_transit_minutes")
    )

    # Calculate performance percentages
    result = (
        result
        .withColumn(
            "on_time_rate_percentage",
            F.when(
                F.col("delivered_deliveries") > 0,
                F.col("on_time_deliveries") /
                F.col("delivered_deliveries") * 100
            ).otherwise(0)
        )
        .withColumn(
            "avg_delay_minutes",
            F.when(
                F.col("late_deliveries") > 0,
                F.col("total_delay_minutes") /
                F.col("late_deliveries")
            ).otherwise(0)
        )
        .withColumn(
            "failure_rate_percentage",
            F.when(
                (F.col("delivered_deliveries") +
                 F.col("failed_deliveries")) > 0,
                F.col("failed_deliveries") /
                (
                    F.col("delivered_deliveries") +
                    F.col("failed_deliveries")
                ) * 100
            ).otherwise(0)
        )
    )

    return result




# ==========================================
# GOLD LAYER - DRIVER PERFORMANCE
# ==========================================

@dp.materialized_view(name="gold_driver_performance")
def gold_driver_performance():

    # Read Silver tables
    deliveries = dp.read("silver_deliveries")
    drivers = dp.read("silver_drivers")
    routes = dp.read("silver_routes")

    # Add delivery metrics
    deliveries = (
        deliveries
        .withColumn(
            "is_on_time",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") <= F.col("promised_delivery_time"))
        )
        .withColumn(
            "is_late",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") > F.col("promised_delivery_time"))
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late"),
                (
                    F.col("actual_delivery_time").cast("long") -
                    F.col("promised_delivery_time").cast("long")
                ) / 60
            ).otherwise(0)
        )
    )

    # Join driver information
    driver_data = drivers.select(
        "driver_id",
        "driver_name",
        "hub_id",
        "hub_name",
        "experience_years"
    )

    df = deliveries.join(
        driver_data,
        on="driver_id",
        how="left"
    )

    # Join route information for distance
    route_data = routes.select(
        "route_id",
        "distance_km"
    )

    df = df.join(
        route_data,
        on="route_id",
        how="left"
    )

    # Replace missing driver information
    df = (
        df
        .withColumn(
            "driver_name",
            F.coalesce(F.col("driver_name"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "hub_id",
            F.coalesce(F.col("hub_id"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "hub_name",
            F.coalesce(F.col("hub_name"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "experience_years",
            F.coalesce(F.col("experience_years"), F.lit(-1))
        )
        .withColumn(
            "distance_km",
            F.coalesce(F.col("distance_km"), F.lit(0.0))
        )
    )

    # Group by driver
    result = df.groupBy(
        "driver_id",
        "driver_name",
        "hub_id",
        "hub_name",
        "experience_years"
    ).agg(

        F.count("*").alias("total_deliveries"),

        F.sum(
            F.when(F.col("delivery_status") == "DELIVERED", 1).otherwise(0)
        ).alias("delivered_deliveries"),

        F.sum(
            F.when(F.col("is_on_time"), 1).otherwise(0)
        ).alias("on_time_deliveries"),

        F.sum(
            F.when(F.col("is_late"), 1).otherwise(0)
        ).alias("late_deliveries"),

        F.sum(
            F.when(F.col("delivery_status") == "FAILED", 1).otherwise(0)
        ).alias("failed_deliveries"),

        F.sum("delay_minutes").alias("total_delay_minutes"),

        F.sum("distance_km").alias("total_distance_km")
    )

    # Calculate performance metrics
    result = (
        result
        .withColumn(
            "on_time_rate_percentage",
            F.when(
                F.col("delivered_deliveries") > 0,
                F.col("on_time_deliveries") /
                F.col("delivered_deliveries") * 100
            ).otherwise(0)
        )
        .withColumn(
            "avg_delay_minutes",
            F.when(
                F.col("late_deliveries") > 0,
                F.col("total_delay_minutes") /
                F.col("late_deliveries")
            ).otherwise(0)
        )
    )

    return result



# ==========================================
# GOLD LAYER - VEHICLE PERFORMANCE
# ==========================================

@dp.materialized_view(name="gold_vehicle_performance")
def gold_vehicle_performance():

    # Read Silver tables
    deliveries = dp.read("silver_deliveries")
    vehicles = dp.read("silver_vehicles")

    # Add delivery metrics
    deliveries = (
        deliveries
        .withColumn(
            "is_on_time",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") <= F.col("promised_delivery_time"))
        )
        .withColumn(
            "is_late",
            (F.col("delivery_status") == "DELIVERED") &
            (F.col("actual_delivery_time") > F.col("promised_delivery_time"))
        )
        .withColumn(
            "delay_minutes",
            F.when(
                F.col("is_late"),
                (
                    F.col("actual_delivery_time").cast("long") -
                    F.col("promised_delivery_time").cast("long")
                ) / 60
            ).otherwise(0)
        )
    )

    # Select vehicle information
    vehicle_data = vehicles.select(
        "vehicle_id",
        "registration_number",
        "vehicle_type",
        "hub_id",
        "hub_name",
        "capacity_kg"
    )

    # Join deliveries with vehicles
    df = deliveries.join(
        vehicle_data,
        on="vehicle_id",
        how="left"
    )

    # Calculate vehicle performance
    result = (
        df.groupBy(
            "vehicle_id",
            "registration_number",
            "vehicle_type",
            "hub_id",
            "hub_name",
            "capacity_kg"
        )
        .agg(
            F.count("*").alias("total_deliveries"),

            F.sum(
                F.when(
                    F.col("delivery_status") == "DELIVERED", 1
                ).otherwise(0)
            ).alias("delivered_deliveries"),

            F.sum(
                F.col("is_on_time").cast("int")
            ).alias("on_time_deliveries"),

            F.sum(
                F.col("is_late").cast("int")
            ).alias("late_deliveries"),

            F.sum(
                F.when(
                    F.col("delivery_status") == "FAILED", 1
                ).otherwise(0)
            ).alias("failed_deliveries"),

            F.sum(
                F.when(
                    F.col("is_late") &
                    (F.col("delay_reason") == "VEHICLE_BREAKDOWN"),
                    1
                ).otherwise(0)
            ).alias("breakdown_delays"),

            F.sum("delay_minutes").alias("total_delay_minutes"),

            F.sum("package_weight_kg").alias("total_weight_kg"),

            F.avg(
                F.when(
                    F.col("capacity_kg") > 0,
                    F.col("package_weight_kg") /
                    F.col("capacity_kg") * 100
                )
            ).alias("avg_load_utilization_percentage")
        )
    )

    # Calculate percentages
    result = (
        result
        .withColumn(
            "on_time_rate_percentage",
            F.when(
                F.col("delivered_deliveries") > 0,
                F.col("on_time_deliveries") /
                F.col("delivered_deliveries") * 100
            ).otherwise(0)
        )
        .withColumn(
            "avg_delay_minutes",
            F.when(
                F.col("late_deliveries") > 0,
                F.col("total_delay_minutes") /
                F.col("late_deliveries")
            ).otherwise(0)
        )
    )

    return result


