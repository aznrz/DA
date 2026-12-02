-- Схема данных интернет-магазина (PostgreSQL).
-- Запуск из папки SQL/data:  psql -d <база> -f schema.sql

DROP TABLE IF EXISTS events, orders, users;

CREATE TABLE users (
    user_id     INT PRIMARY KEY,
    signup_date DATE        NOT NULL,
    country     VARCHAR(20) NOT NULL,
    channel     VARCHAR(20) NOT NULL   -- organic / ads / social / referral
);

CREATE TABLE orders (
    order_id INT PRIMARY KEY,
    user_id  INT           NOT NULL REFERENCES users (user_id),
    order_ts TIMESTAMP     NOT NULL,
    amount   NUMERIC(10,2) NOT NULL,
    status   VARCHAR(10)   NOT NULL    -- completed / cancelled / refunded
);

CREATE TABLE events (
    user_id    INT         NOT NULL REFERENCES users (user_id),
    event_ts   TIMESTAMP   NOT NULL,
    event_type VARCHAR(20) NOT NULL    -- visit / view_product / add_to_cart / checkout / purchase
);

CREATE INDEX ON orders (user_id, order_ts);
CREATE INDEX ON events (user_id, event_ts);

\copy users  FROM 'users.csv'  WITH (FORMAT csv, HEADER true)
\copy orders FROM 'orders.csv' WITH (FORMAT csv, HEADER true)
\copy events FROM 'events.csv' WITH (FORMAT csv, HEADER true)
