-- NYC Taxi Data Engineering | Athena SQL Queries
-- Database: taxi_raw_db
-- Confirm schemas with DESCRIBE before final execution.

-- Q1 — Trip volume and date coverage
SELECT
    COUNT(*) AS total_trips,
    COUNT(DISTINCT pickup_date) AS active_days,
    MIN(pickup_date) AS first_trip_date,
    MAX(pickup_date) AS last_trip_date
FROM taxi_raw_db.curated_fact_taxi_trips;

-- Q2 — Revenue and average trip measures
SELECT
    COUNT(*) AS total_trips,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(total_amount), 2) AS average_trip_amount,
    ROUND(AVG(trip_distance), 2) AS average_distance
FROM taxi_raw_db.curated_fact_taxi_trips;
-- Q3 — Top pickup zones
SELECT
    z.zone_name,
    z.borough,
    COUNT(*) AS total_trips,
    ROUND(SUM(f.total_amount), 2) AS total_revenue
FROM taxi_raw_db.curated_fact_taxi_trips f
JOIN taxi_raw_db.curated_dim_zone z
  ON f.pickup_zone_id = z.zone_id
GROUP BY z.zone_name, z.borough
ORDER BY total_trips DESC
LIMIT 10;

-- Q4 — Trips by payment method
SELECT
    p.payment_name,
    COUNT(*) AS total_trips,
    ROUND(SUM(f.total_amount), 2) AS total_revenue
FROM taxi_raw_db.curated_fact_taxi_trips f
JOIN taxi_raw_db.curated_dim_payment p
  ON f.payment_type_key = p.payment_type_key
GROUP BY p.payment_name
ORDER BY total_trips DESC;
-- Q5 — Monthly trips and revenue
SELECT
    d.year,
    d.month,
    COUNT(*) AS total_trips,
    ROUND(SUM(f.total_amount), 2) AS monthly_revenue,
    ROUND(AVG(f.trip_distance), 2) AS average_distance
FROM taxi_raw_db.curated_fact_taxi_trips f
JOIN taxi_raw_db.curated_dim_date d
  ON f.date_key = d.date_key
GROUP BY d.year, d.month
ORDER BY d.year, d.month;
