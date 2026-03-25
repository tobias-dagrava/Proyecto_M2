--queries basicas
--Vehículos activos con su última fecha de mantenimiento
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

--Conductores con licencias vencidas o por vencer en menos de 30 días
SELECT 
    driver_id,
    first_name || ' ' || last_name AS driver_name,
    license_number,
    license_expiry
FROM drivers
WHERE license_expiry <= CURRENT_DATE + INTERVAL '30 days'
ORDER BY license_expiry;

--Promedio de peso total transportado por tipo de vehículo
SELECT 
    v.vehicle_type,
    ROUND(AVG(t.total_weight_kg), 2) AS avg_weight_kg
FROM trips t
JOIN vehicles v ON t.vehicle_id = v.vehicle_id
GROUP BY v.vehicle_type
ORDER BY avg_weight_kg DESC;

--queries intermedias
--Promedio de entregas por conductor en los últimos 6 meses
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

--Costos totales de mantenimiento por tipo de vehículo
SELECT 
    v.vehicle_type,
    ROUND(SUM(m.cost), 2) AS total_maintenance_cost
FROM vehicles v
JOIN maintenance m ON v.vehicle_id = m.vehicle_id
GROUP BY v.vehicle_type
ORDER BY total_maintenance_cost DESC;

--Rutas con duración promedio superior a 8 horas
SELECT 
    r.route_code,
    r.origin_city,
    r.destination_city,
    ROUND(AVG(r.estimated_duration_hours), 2) AS avg_duration
FROM routes r
GROUP BY r.route_code, r.origin_city, r.destination_city
HAVING AVG(r.estimated_duration_hours) > 8;

--Conductores con más de 100 viajes realizados
SELECT 
    d.driver_id,
    d.first_name || ' ' || d.last_name AS driver_name,
    COUNT(t.trip_id) AS total_trips
FROM drivers d
JOIN trips t ON d.driver_id = t.driver_id
GROUP BY d.driver_id, driver_name
HAVING COUNT(t.trip_id) > 100
ORDER BY total_trips DESC;

--vehículos con más viajes que el promedio general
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

--queries complejas
--viajes con eficiencia promedio de combustible por vehículo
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

--ranking de conductores por número de entregas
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

--entregas fuera de horario promedio del viaje
SELECT 
    del.delivery_id,
    del.tracking_number,
    del.delivered_datetime,
    t.departure_datetime,
    t.arrival_datetime
FROM deliveries del
JOIN trips t ON del.trip_id = t.trip_id
WHERE del.delivered_datetime > (
    SELECT AVG(arrival_datetime - departure_datetime)
    FROM trips t2
    WHERE t2.vehicle_id = t.vehicle_id
);

--ranking de eficiencia por ruta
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


