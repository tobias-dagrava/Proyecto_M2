import random
from datetime import datetime, timedelta
from faker import Faker
import pandas as pd
from sqlalchemy import create_engine
from tqdm import tqdm

# ==============================
# CONFIGURACIÓN DE CONEXIÓN
# ==============================
DB_USER = "postgres"
DB_PASS = "1234"
DB_HOST = "localhost"
DB_NAME = "fleetlogix"

engine = create_engine(f"postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}/{DB_NAME}")
fake = Faker('es_ES')

# ==============================
# 1️⃣ TABLAS MAESTRAS
# ==============================

# ---- vehicles (200 registros)
vehicle_types = ["Camión Grande", "Camión Mediano", "Van", "Motocicleta"]
fuel_types = ["Diesel", "Nafta", "Eléctrico", "Híbrido"]

vehicles = pd.DataFrame([{
    "license_plate": fake.unique.license_plate(),
    "vehicle_type": random.choice(vehicle_types),
    "capacity_kg": round(random.uniform(500, 30000), 2),
    "fuel_type": random.choice(fuel_types),
    "acquisition_date": fake.date_between(start_date="-5y", end_date="today"),
    "status": random.choice(["active", "maintenance", "inactive"])
} for _ in range(200)])


# ---- drivers (400 registros)
drivers = pd.DataFrame([{
    "employee_code": f"EMP{1000 + i}",
    "first_name": fake.first_name(),
    "last_name": fake.last_name(),
    "license_number": f"LIC{fake.unique.random_int(10000, 99999)}",
    "license_expiry": fake.date_between(start_date="+1y", end_date="+6y"),
    "phone": fake.phone_number(),
    "hire_date": fake.date_between(start_date="-10y", end_date="-1y"),
    "status": random.choice(["active", "on_leave", "retired"])
} for i in range(400)])


# ---- routes (50 registros)
cities = ["Buenos Aires", "Córdoba", "Rosario", "Mendoza", "La Plata"]

routes = pd.DataFrame([{
    "route_code": f"R{i:03d}",
    "origin_city": random.choice(cities),
    "destination_city": random.choice([c for c in cities if c != cities[i % len(cities)]]),
    "distance_km": round(random.uniform(50, 1200), 2),
    "estimated_duration_hours": round(random.uniform(1, 20), 2),
    "toll_cost": round(random.uniform(100, 2000), 2)
} for i in range(50)])


# ==============================
# 2️⃣ TABLAS TRANSACCIONALES
# ==============================

# ---- trips (100000 registros)
trip_records = []
start_date = datetime.now() - timedelta(days=730)  # últimos 2 años
for _ in tqdm(range(100000), desc="Generando trips"):
    dep_time = fake.date_time_between(start_date=start_date, end_date="now")
    arr_time = dep_time + timedelta(hours=random.uniform(1, 30))
    trip_records.append({
        "vehicle_id": random.randint(1, len(vehicles)),
        "driver_id": random.randint(1, len(drivers)),
        "route_id": random.randint(1, len(routes)),
        "departure_datetime": dep_time,
        "arrival_datetime": arr_time,
        "fuel_consumed_liters": round(random.uniform(10, 300), 2),
        "total_weight_kg": round(random.uniform(100, 20000), 2),
        "status": random.choice(["completed", "in_progress", "cancelled"])
    })

trips = pd.DataFrame(trip_records)


# ---- deliveries (400000 registros)
delivery_records = []
tracking_nums = set()

for trip_id in tqdm(range(1, len(trips) + 1), desc="Generando deliveries"):
    num_deliveries = random.choices([2, 3, 4, 5, 6], weights=[0.1, 0.15, 0.5, 0.15, 0.1])[0]
    for _ in range(num_deliveries):
        tn = f"TRK{fake.unique.random_int(100000, 999999)}"
        delivery_records.append({
            "trip_id": trip_id,
            "tracking_number": tn,
            "customer_name": fake.name(),
            "delivery_address": fake.address().replace("\n", ", "),
            "package_weight_kg": round(random.uniform(1, 200), 2),
            "scheduled_datetime": fake.date_time_between(start_date="-2y", end_date="now"),
            "delivered_datetime": fake.date_time_between(start_date="-2y", end_date="now"),
            "delivery_status": random.choice(["pending", "in_transit", "delivered", "failed"]),
            "recipient_signature": random.choice([True, False])
        })

deliveries = pd.DataFrame(delivery_records[:400000])  # limitar a 400k


# ---- maintenance (5000 registros)
maintenance_types = [
    "Cambio de aceite",
    "Revisión de frenos",
    "Cambio de llantas",
    "Mantenimiento general",
    "Revisión de motor",
    "Alineación y balanceo"
]

maintenance = pd.DataFrame([{
    "vehicle_id": random.randint(1, len(vehicles)),
    "maintenance_date": fake.date_between(start_date="-2y", end_date="today"),
    "maintenance_type": random.choice(maintenance_types),
    "description": fake.sentence(),
    "cost": round(random.uniform(5000, 200000), 2),
    "next_maintenance_date": fake.date_between(start_date="today", end_date="+6m"),
    "performed_by": fake.company()
} for _ in range(5000)])


# ==============================
# 3️⃣ INSERCIÓN EN POSTGRESQL
# ==============================
print("\nInsertando datos en PostgreSQL...")

vehicles.to_sql("vehicles", engine, if_exists="append", index=False)
drivers.to_sql("drivers", engine, if_exists="append", index=False)
routes.to_sql("routes", engine, if_exists="append", index=False)
trips.to_sql("trips", engine, if_exists="append", index=False)
deliveries.to_sql("deliveries", engine, if_exists="append", index=False)
maintenance.to_sql("maintenance", engine, if_exists="append", index=False)

print("\n✅ Inserción completada exitosamente en todas las tablas.")
