-- =====================================================
-- ÍNDICE 1: Optimización para JOINs frecuentes en trips
-- =====================================================
-- Justificación: Las queries 4-12 hacen JOIN intensivo entre trips y otras tablas
-- Queries beneficiadas: 4, 5, 6, 7, 9, 10, 11
CREATE INDEX idx_trips_composite_joins ON trips(vehicle_id, driver_id, route_id, departure_datetime)
WHERE status = 'completed';

-- =====================================================
-- ÍNDICE 2: Optimización para análisis temporal de deliveries
-- =====================================================
-- Justificación: Queries 8, 12 filtran y agrupan por scheduled_datetime
-- Queries beneficiadas: 4, 8, 12
CREATE INDEX idx_deliveries_scheduled_datetime ON deliveries(scheduled_datetime, delivery_status)
WHERE delivery_status = 'delivered';

-- =====================================================
-- ÍNDICE 3: Optimización para mantenimiento por vehículo
-- =====================================================
-- Justificación: Query 9 necesita acceso rápido a mantenimientos por vehículo
-- Queries beneficiadas: 9
CREATE INDEX idx_maintenance_vehicle_cost ON maintenance(vehicle_id, cost);

-- =====================================================
-- ÍNDICE 4: Optimización para análisis de conductores
-- =====================================================
-- Justificación: Queries 5, 6, 10 filtran por conductores activos
-- Queries beneficiadas: 2, 5, 6, 10
CREATE INDEX idx_drivers_status_license ON drivers(status, license_expiry)
WHERE status = 'active';

-- =====================================================
-- ÍNDICE 5: Optimización para métricas de rutas
-- =====================================================
-- Justificación: Query 7 calcula consumo por ruta
-- Queries beneficiadas: 4, 7, 9, 10
CREATE INDEX idx_routes_metrics ON routes(route_id, distance_km, destination_city);

-- =====================================================
-- COMANDOS PARA VERIFICAR ÍNDICES CREADOS
-- =====================================================
SELECT 
    schemaname,
    tablename,
    indexname,
    indexdef
FROM pg_indexes
WHERE schemaname = 'public'
    AND indexname LIKE 'idx_%'
ORDER BY tablename, indexname;

-- =====================================================
-- MANTENIMIENTO DE ÍNDICES
-- =====================================================
ANALYZE vehicles;
ANALYZE drivers;
ANALYZE routes;
ANALYZE trips;
ANALYZE deliveries;
ANALYZE maintenance;

--queries de fleetlogix para prueba antes y despues de los indices

-- Vehículos activos con su última fecha de mantenimiento
EXPLAIN ANALYZE
SELECT 
    v.vehicle_id,
    v.license_plate,
    v.vehicle_type,
    MAX(m.maintenance_date) AS last_maintenance_date
FROM vehicles v
LEFT JOIN maintenance m ON v.vehicle_id = m.vehicle_id
WHERE v.status = 'active'
GROUP BY v.vehicle_id, v.license_plate, v.vehicle_type
ORDER BY last_maintenance_date DESC;

-- Conductores con licencias vencidas o por vencer en menos de 30 días
EXPLAIN ANALYZE
SELECT 
    driver_id,
    first_name || ' ' || last_name AS driver_name,
    license_number,
    license_expiry
FROM drivers
WHERE license_expiry <= CURRENT_DATE + INTERVAL '30 days'
ORDER BY license_expiry;

-- Promedio de peso total transportado por tipo de vehículo
EXPLAIN ANALYZE
SELECT 
    v.vehicle_type,
    ROUND(AVG(t.total_weight_kg), 2) AS avg_weight_kg
FROM trips t
JOIN vehicles v ON t.vehicle_id = v.vehicle_id
GROUP BY v.vehicle_type
ORDER BY avg_weight_kg DESC;


-- QUERIES INTERMEDIAS

-- Promedio de entregas por conductor en los últimos 6 meses
EXPLAIN ANALYZE
SELECT 
    d.driver_id,
    d.first_name || ' ' || d.last_name AS driver_name,
    COUNT(DISTINCT del.delivery_id) / COUNT(DISTINCT t.trip_id)::DECIMAL AS avg_deliveries_per_trip
FROM drivers d
JOIN trips t ON d.driver_id = t.driver_id
JOIN deliveries del ON t.trip_id = del.trip_id
WHERE t.departure_datetime >= CURRENT_DATE - INTERVAL '6 months'
GROUP BY d.driver_id, driver_name
ORDER BY avg_deliveries_per_trip DESC;

-- Costos totales de mantenimiento por tipo de vehículo
EXPLAIN ANALYZE
SELECT 
    v.vehicle_type,
    ROUND(SUM(m.cost), 2) AS total_maintenance_cost
FROM vehicles v
JOIN maintenance m ON v.vehicle_id = m.vehicle_id
GROUP BY v.vehicle_type
ORDER BY total_maintenance_cost DESC;

-- Rutas con duración promedio superior a 8 horas
EXPLAIN ANALYZE
SELECT 
    r.route_code,
    r.origin_city,
    r.destination_city,
    ROUND(AVG(r.estimated_duration_hours), 2) AS avg_duration
FROM routes r
GROUP BY r.route_code, r.origin_city, r.destination_city
HAVING AVG(r.estimated_duration_hours) > 8;

-- Conductores con más de 100 viajes realizados
EXPLAIN ANALYZE
SELECT 
    d.driver_id,
    d.first_name || ' ' || d.last_name AS driver_name,
    COUNT(t.trip_id) AS total_trips
FROM drivers d
JOIN trips t ON d.driver_id = t.driver_id
GROUP BY d.driver_id, driver_name
HAVING COUNT(t.trip_id) > 100
ORDER BY total_trips DESC;

-- Vehículos con más viajes que el promedio general
EXPLAIN ANALYZE
SELECT 
    v.vehicle_id,
    v.license_plate,
    COUNT(t.trip_id) AS total_trips
FROM vehicles v
JOIN trips t ON v.vehicle_id = t.vehicle_id
GROUP BY v.vehicle_id, v.license_plate
HAVING COUNT(t.trip_id) > (
    SELECT AVG(trip_count)
    FROM (
        SELECT COUNT(*) AS trip_count
        FROM trips
        GROUP BY vehicle_id
    ) AS sub
)
ORDER BY total_trips DESC;


-- QUERIES COMPLEJAS

-- Viajes con eficiencia promedio de combustible por vehículo
EXPLAIN ANALYZE
WITH fuel_efficiency AS (
    SELECT 
        v.vehicle_id,
        v.license_plate,
        AVG(t.total_weight_kg / NULLIF(t.fuel_consumed_liters, 0)) AS avg_efficiency
    FROM vehicles v
    JOIN trips t ON v.vehicle_id = t.vehicle_id
    GROUP BY v.vehicle_id, v.license_plate
)
SELECT * FROM fuel_efficiency
ORDER BY avg_efficiency DESC;

-- Ranking de conductores por número de entregas
EXPLAIN ANALYZE
SELECT 
    d.driver_id,
    d.first_name || ' ' || d.last_name AS driver_name,
    COUNT(del.delivery_id) AS total_deliveries,
    RANK() OVER (ORDER BY COUNT(del.delivery_id) DESC) AS driver_rank
FROM drivers d
JOIN trips t ON d.driver_id = t.driver_id
JOIN deliveries del ON t.trip_id = del.trip_id
GROUP BY d.driver_id, driver_name
ORDER BY driver_rank;

-- Entregas fuera de horario promedio del viaje
EXPLAIN ANALYZE
WITH avg_durations AS (
  SELECT
    vehicle_id,
    AVG(arrival_datetime - departure_datetime) AS avg_duration
  FROM trips
  WHERE arrival_datetime IS NOT NULL
    AND departure_datetime IS NOT NULL
  GROUP BY vehicle_id
)
SELECT
  del.delivery_id,
  del.tracking_number,
  del.delivered_datetime,
  t.departure_datetime,
  t.arrival_datetime,
  ad.avg_duration
FROM deliveries del
JOIN trips t ON del.trip_id = t.trip_id
JOIN avg_durations ad ON ad.vehicle_id = t.vehicle_id
WHERE del.delivered_datetime IS NOT NULL
  AND t.departure_datetime IS NOT NULL
  AND t.arrival_datetime IS NOT NULL
  AND del.delivered_datetime > (t.departure_datetime + ad.avg_duration);


-- Ranking de eficiencia por ruta
EXPLAIN ANALYZE
WITH route_stats AS (
    SELECT 
        r.route_id,
        r.route_code,
        AVG(t.fuel_consumed_liters) AS avg_fuel,
        AVG(EXTRACT(EPOCH FROM (t.arrival_datetime - t.departure_datetime)) / 3600) AS avg_hours,
        COUNT(del.delivery_id) AS total_deliveries
    FROM routes r
    JOIN trips t ON r.route_id = t.route_id
    JOIN deliveries del ON t.trip_id = del.trip_id
    GROUP BY r.route_id, r.route_code
),
ranked AS (
    SELECT 
        route_code,
        total_deliveries,
        avg_fuel,
        avg_hours,
        ROUND((total_deliveries / NULLIF(avg_fuel * avg_hours, 0)), 2) AS efficiency_score,
        RANK() OVER (ORDER BY (total_deliveries / NULLIF(avg_fuel * avg_hours, 0)) DESC) AS efficiency_rank
    FROM route_stats
)
SELECT * FROM ranked
ORDER BY efficiency_rank;


