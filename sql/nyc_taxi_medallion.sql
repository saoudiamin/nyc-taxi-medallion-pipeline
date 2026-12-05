-- =============================================================================
-- PROJET : NYC TLC Yellow Taxi — Pipeline ETL & Data Warehouse (Medallion)
-- AUTEUR : Mohamed Amin Saoudi
-- SGBD   : PostgreSQL
-- =============================================================================


-- =============================================================================
-- 1. CRÉATION DES SCHÉMAS (SILVER & GOLD)
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS datamart;


-- =============================================================================
-- 2. COUCHE SILVER (dwh) — CRÉATION DU MODÈLE EN ÉTOILE
-- =============================================================================

-- Dimension : Fournisseurs (Vendors)
CREATE TABLE IF NOT EXISTS dwh.dim_vendor (
    vendor_id   INT PRIMARY KEY,
    vendor_name VARCHAR(100)
);

-- Dimension : Codes tarifaires (Ratecodes)
CREATE TABLE IF NOT EXISTS dwh.dim_ratecode (
    ratecode_id          INT PRIMARY KEY,
    ratecode_description VARCHAR(100)
);

-- Dimension : Types de paiement (Payment Types)
CREATE TABLE IF NOT EXISTS dwh.dim_payment (
    payment_type_id     INT PRIMARY KEY,
    payment_description VARCHAR(100)
);

-- Dimension : Zones géographiques (Pickup / Dropoff)
CREATE TABLE IF NOT EXISTS dwh.dim_zone (
    location_id  INT PRIMARY KEY,
    borough      VARCHAR(100),
    zone_name    VARCHAR(150),
    service_zone VARCHAR(100)
);

-- Table de faits : Trajets (Fact Trips)
CREATE TABLE IF NOT EXISTS dwh.fact_trips (
    trip_id               BIGSERIAL PRIMARY KEY,
    vendor_id             INT REFERENCES dwh.dim_vendor(vendor_id),
    pickup_datetime       TIMESTAMP WITHOUT TIME ZONE,
    dropoff_datetime      TIMESTAMP WITHOUT TIME ZONE,
    pu_location_id        INT REFERENCES dwh.dim_zone(location_id),
    do_location_id        INT REFERENCES dwh.dim_zone(location_id),
    ratecode_id           INT REFERENCES dwh.dim_ratecode(ratecode_id),
    payment_type_id       INT REFERENCES dwh.dim_payment(payment_type_id),
    store_and_fwd_flag    VARCHAR(10),
    passenger_count       INT,
    trip_distance         REAL,
    trip_duration_minutes NUMERIC(10, 2),
    fare_amount           REAL,
    extra                 REAL,
    mta_tax               REAL,
    tip_amount            REAL,
    tolls_amount          REAL,
    improvement_surcharge REAL,
    congestion_surcharge  DOUBLE PRECISION,
    airport_fee           REAL,
    cbd_congestion_fee    REAL,
    total_amount          REAL
);


-- =============================================================================
-- 3. CHARGEMENT BRONZE (public.nyc_taxi_dw) -> SILVER (dwh)
--    (Exécuté automatiquement par la tâche Airflow : load_dwh_silver)
-- =============================================================================

-- Vider fact_trips avant rechargement pour éviter les doublons
TRUNCATE TABLE dwh.fact_trips RESTART IDENTITY;

-- 3.1 Chargement dim_vendor
INSERT INTO dwh.dim_vendor (vendor_id, vendor_name)
SELECT DISTINCT "VendorID"::INT,
    CASE "VendorID"::INT
        WHEN 1 THEN 'Creative Mobile Technologies'
        WHEN 2 THEN 'VeriFone Inc.'
        ELSE 'Unknown'
    END
FROM public.nyc_taxi_dw
WHERE "VendorID" IS NOT NULL
ON CONFLICT (vendor_id) DO NOTHING;

-- 3.2 Chargement dim_ratecode
INSERT INTO dwh.dim_ratecode (ratecode_id, ratecode_description)
SELECT DISTINCT "RatecodeID"::INT,
    CASE "RatecodeID"::INT
        WHEN 1 THEN 'Standard rate'
        WHEN 2 THEN 'JFK'
        WHEN 3 THEN 'Newark'
        WHEN 4 THEN 'Nassau or Westchester'
        WHEN 5 THEN 'Negotiated fare'
        WHEN 6 THEN 'Group ride'
        ELSE 'Unknown'
    END
FROM public.nyc_taxi_dw
WHERE "RatecodeID" IS NOT NULL
ON CONFLICT (ratecode_id) DO NOTHING;

-- 3.3 Chargement dim_payment
INSERT INTO dwh.dim_payment (payment_type_id, payment_description)
SELECT DISTINCT payment_type,
    CASE payment_type
        WHEN 1 THEN 'Credit card'
        WHEN 2 THEN 'Cash'
        WHEN 3 THEN 'No charge'
        WHEN 4 THEN 'Dispute'
        WHEN 5 THEN 'Unknown'
        WHEN 6 THEN 'Voided trip'
        ELSE 'Other'
    END
FROM public.nyc_taxi_dw
WHERE payment_type IS NOT NULL
ON CONFLICT (payment_type_id) DO NOTHING;

-- 3.4 Chargement dim_zone (Pickup + sécurité Dropoff)
INSERT INTO dwh.dim_zone (location_id, borough, zone_name, service_zone)
SELECT DISTINCT "PULocationID", "Borough", "Zone", service_zone
FROM public.nyc_taxi_dw
WHERE "PULocationID" IS NOT NULL
ON CONFLICT (location_id) DO NOTHING;

INSERT INTO dwh.dim_zone (location_id, borough, zone_name, service_zone)
SELECT DISTINCT "DOLocationID", 'Unknown', 'Unknown', 'Unknown'
FROM public.nyc_taxi_dw
WHERE "DOLocationID" IS NOT NULL
ON CONFLICT (location_id) DO NOTHING;

-- 3.5 Chargement fact_trips
INSERT INTO dwh.fact_trips (
    vendor_id, pickup_datetime, dropoff_datetime,
    pu_location_id, do_location_id, ratecode_id, payment_type_id,
    store_and_fwd_flag, passenger_count, trip_distance,
    trip_duration_minutes, fare_amount, extra, mta_tax,
    tip_amount, tolls_amount, improvement_surcharge,
    congestion_surcharge, airport_fee, cbd_congestion_fee, total_amount
)
SELECT
    "VendorID"::INT,
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    "PULocationID",
    "DOLocationID",
    "RatecodeID"::INT,
    payment_type,
    store_and_fwd_flag,
    passenger_count::INT,
    trip_distance,
    ROUND((EXTRACT(EPOCH FROM (tpep_dropoff_datetime - tpep_pickup_datetime)) / 60.0)::NUMERIC, 2),
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    congestion_surcharge,
    "Airport_fee",
    cbd_congestion_fee,
    total_amount
FROM public.nyc_taxi_dw;


-- =============================================================================
-- 4. COUCHE GOLD (datamart) — VUES ANALYTIQUES POUR TABLEAU
-- =============================================================================

-- 4.1 KPIs Globaux
CREATE OR REPLACE VIEW datamart.vw_kpi_global AS
SELECT
    COUNT(*)                              AS total_trips,
    ROUND(SUM(total_amount)::NUMERIC, 2)  AS total_revenue,
    ROUND(AVG(total_amount)::NUMERIC, 2)  AS avg_fare_total,
    ROUND(AVG(trip_distance)::NUMERIC, 2) AS avg_distance_miles,
    ROUND(AVG(trip_duration_minutes), 2)  AS avg_duration_minutes,
    ROUND(SUM(tip_amount)::NUMERIC, 2)    AS total_tips
FROM dwh.fact_trips;

-- 4.2 Demande par heure
CREATE OR REPLACE VIEW datamart.vw_hourly_demand AS
SELECT
    EXTRACT(HOUR FROM pickup_datetime)::INT AS pickup_hour,
    COUNT(*)                                AS total_trips,
    ROUND(SUM(total_amount)::NUMERIC, 2)    AS total_revenue,
    ROUND(AVG(trip_duration_minutes), 2)    AS avg_duration_minutes
FROM dwh.fact_trips
GROUP BY EXTRACT(HOUR FROM pickup_datetime)::INT
ORDER BY pickup_hour;

-- 4.3 Performance par zone de prise en charge (Pickup Zone)
CREATE OR REPLACE VIEW datamart.vw_zone_performance AS
SELECT
    z.location_id,
    z.borough,
    z.zone_name,
    z.service_zone,
    COUNT(f.trip_id)                       AS total_trips,
    ROUND(SUM(f.total_amount)::NUMERIC, 2) AS total_revenue,
    ROUND(AVG(f.total_amount)::NUMERIC, 2) AS avg_revenue
FROM dwh.fact_trips f
JOIN dwh.dim_zone z ON f.pu_location_id = z.location_id
GROUP BY z.location_id, z.borough, z.zone_name, z.service_zone
ORDER BY total_trips DESC;

-- 4.4 Répartition par mode de paiement et tarif
CREATE OR REPLACE VIEW datamart.vw_payment_and_rates AS
SELECT
    p.payment_description,
    r.ratecode_description,
    COUNT(f.trip_id)                       AS total_trips,
    ROUND(SUM(f.total_amount)::NUMERIC, 2) AS total_revenue,
    ROUND(SUM(f.tip_amount)::NUMERIC, 2)   AS total_tips
FROM dwh.fact_trips f
LEFT JOIN dwh.dim_payment p ON f.payment_type_id = p.payment_type_id
LEFT JOIN dwh.dim_ratecode r ON f.ratecode_id = r.ratecode_id
GROUP BY p.payment_description, r.ratecode_description
ORDER BY total_trips DESC;


-- =============================================================================
-- 5. REQUÊTES DE VÉRIFICATION
-- =============================================================================
SELECT 'Bronze (public.nyc_taxi_dw)' AS couche, COUNT(*) AS nb_lignes FROM public.nyc_taxi_dw
UNION ALL
SELECT 'Silver (dwh.fact_trips)', COUNT(*) FROM dwh.fact_trips
UNION ALL
SELECT 'Gold (vw_kpi_global)', COUNT(*) FROM datamart.vw_kpi_global;
