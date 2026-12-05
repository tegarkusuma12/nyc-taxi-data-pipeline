CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE,
    year INTEGER,
    month INTEGER,
    day INTEGER,
    day_of_week INTEGER
);

CREATE TABLE IF NOT EXISTS dim_zone (
    location_id INTEGER PRIMARY KEY,
    borough VARCHAR,
    zone_name VARCHAR,
    service_zone VARCHAR
);

CREATE TABLE IF NOT EXISTS dim_payment (
    payment_type_id INTEGER PRIMARY KEY,
    payment_name VARCHAR
);

CREATE TABLE IF NOT EXISTS fact_trips (
    trip_id VARCHAR PRIMARY KEY,
    date_key INTEGER,
    pickup_location_id INTEGER,
    dropoff_location_id INTEGER,
    payment_type_id INTEGER,
    pickup_hour INTEGER,
    passenger_count INTEGER,
    trip_distance DOUBLE,
    trip_duration_min DOUBLE,
    fare_amount DOUBLE,
    tip_amount DOUBLE,
    total_amount DOUBLE,
    is_outlier BOOLEAN,
    batch_period VARCHAR
);
