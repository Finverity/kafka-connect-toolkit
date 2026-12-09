-- Two "services", each with its own database: orders captures its tables with Debezium,
-- billing receives a replica of orders.customers through a JDBC sink.
CREATE DATABASE orders;
CREATE DATABASE billing;

\connect orders
CREATE TABLE customers (
  id         INTEGER PRIMARY KEY,
  name       TEXT NOT NULL,
  email      TEXT,
  status     TEXT NOT NULL DEFAULT 'active',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE orders (
  id          INTEGER PRIMARY KEY,
  customer_id INTEGER NOT NULL REFERENCES customers (id),
  amount      NUMERIC(12, 2) NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO customers (id, name, email) VALUES (1, 'Ada', 'ada@example.com'), (2, 'Grace', 'grace@example.com');
INSERT INTO orders (id, customer_id, amount) VALUES (1, 1, 10.50);

\connect billing
-- The replica only holds the replicated columns; the sink never creates or alters tables.
CREATE TABLE customers (
  id     INTEGER PRIMARY KEY,
  name   TEXT NOT NULL,
  status TEXT NOT NULL
);

-- Used by the end-to-end suite: a second replica target, added to the configuration at run time
-- to prove that a sink added later gets an ad-hoc snapshot through the source's signal table.
\connect postgres
CREATE DATABASE analytics;
\connect analytics
CREATE TABLE customers (
  id     INTEGER PRIMARY KEY,
  name   TEXT NOT NULL,
  status TEXT NOT NULL
);
