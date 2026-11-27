"""Writes a continuous stream of cloud-cost rows into Postgres, with an occasional cost spike."""

import os
import random
import time

import psycopg

DSN = os.environ.get("DSN", "postgresql://postgres:postgres@localhost:5432/app")
RATE = float(os.environ.get("RATE", "5"))
BASE = {"ec2": 12.0, "s3": 4.0, "rds": 9.0, "lambda": 1.5}

with psycopg.connect(DSN, autocommit=True) as conn:
    n = 0
    while True:
        n += 1
        service = random.choice(list(BASE))
        cost = random.gauss(BASE[service], BASE[service] * 0.08)
        if n % 60 == 0:  # injected anomaly
            service, cost = "ec2", BASE["ec2"] * 8
        conn.execute(
            "INSERT INTO cloud_costs (service, region, cost_usd) VALUES (%s, 'ap-south-1', %s)",
            (service, round(cost, 4)),
        )
        if n % 40 == 0:
            conn.execute(
                "UPDATE customers SET plan = (ARRAY['free','pro','enterprise'])[1 + floor(random()*3)::int] WHERE id = 1"
            )
        time.sleep(1 / RATE)
