-- Demo schema, loaded automatically on first start of the compose Postgres container.

CREATE TABLE cloud_costs (
    id        bigserial PRIMARY KEY,
    ts        timestamptz NOT NULL DEFAULT now(),
    service   text        NOT NULL,
    region    text        NOT NULL,
    cost_usd  numeric(12, 4) NOT NULL
);

CREATE TABLE customers (
    id     serial PRIMARY KEY,
    email  text NOT NULL,
    plan   text NOT NULL DEFAULT 'free'
);

INSERT INTO customers (email, plan) VALUES
    ('ada@example.com', 'pro'),
    ('linus@example.com', 'free'),
    ('grace@example.com', 'enterprise');

INSERT INTO cloud_costs (service, region, cost_usd)
SELECT (ARRAY['ec2','s3','rds','lambda'])[1 + (g % 4)], 'ap-south-1', 10 + (g % 7)
FROM generate_series(1, 200) g;
