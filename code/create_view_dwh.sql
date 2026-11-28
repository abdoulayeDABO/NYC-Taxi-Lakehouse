-- CREATE OR REPLACE VIEW nyc_yellow_taxi.v_trips AS
-- SELECT
--   f.year, f.month,
--   d.date, d.day_name, d.is_weekend,
--   f.pickup_hour,
--   pu.borough AS pickup_borough, 
--   pu.zone AS pickup_zone,
--   do_.borough AS dropoff_borough, 
--   do_.zone AS dropoff_zone,
--   p.payment_type_name,
--   r.rate_code_name,
--   v.vendor_name,
--   f.passenger_count, f.trip_distance, f.trip_duration_min,
--   f.fare_amount, f.tip_amount, f.tolls_amount, f.total_amount
-- FROM nyc_yellow_taxi.fact_trips f
-- LEFT JOIN nyc_yellow_taxi.dim_date d ON f.date_key = d.date_key
-- LEFT JOIN nyc_yellow_taxi.dim_location pu ON f.pu_location_id = pu.location_id
-- LEFT JOIN nyc_yellow_taxi.dim_location do_ ON f.do_location_id = do_.location_id
-- LEFT JOIN nyc_yellow_taxi.dim_payment_type p ON f.payment_type_id = p.payment_type_id
-- LEFT JOIN nyc_yellow_taxi.dim_rate_code r ON f.rate_code_id = r.rate_code_id
-- LEFT JOIN nyc_yellow_taxi.dim_vendor v ON f.vendor_id = v.vendor_id;


CREATE OR REPLACE VIEW nyc_yellow_taxi.v_trips AS
SELECT
  f.year,
  f.month,
  f.date_key,
  d.date,
  d.day_name,
  d.day_of_week,
  d.is_weekend,
  f.pickup_hour,
  f.pu_location_id,
  pu.borough AS pickup_borough,
  pu.zone AS pickup_zone,
  f.do_location_id,
  do_.borough AS dropoff_borough,
  do_.zone AS dropoff_zone,
  f.payment_type_id,
  p.payment_type_name,
  f.rate_code_id,
  r.rate_code_name,
  f.vendor_id,
  v.vendor_name,
  f.passenger_count,
  f.trip_distance,
  f.trip_duration_min,
  f.fare_amount,
  f.tip_amount,
  f.tolls_amount,
  f.total_amount,
  1 AS trip_count
FROM nyc_yellow_taxi.fact_trips f
LEFT JOIN nyc_yellow_taxi.dim_date d ON f.date_key = d.date_key
LEFT JOIN nyc_yellow_taxi.dim_location pu ON f.pu_location_id = pu.location_id
LEFT JOIN nyc_yellow_taxi.dim_location do_ ON f.do_location_id = do_.location_id
LEFT JOIN nyc_yellow_taxi.dim_payment_type p ON f.payment_type_id = p.payment_type_id
LEFT JOIN nyc_yellow_taxi.dim_rate_code r ON f.rate_code_id = r.rate_code_id
LEFT JOIN nyc_yellow_taxi.dim_vendor v ON f.vendor_id = v.vendor_id;