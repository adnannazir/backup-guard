-- Fake data for the demo. Generated, so there is nothing real in it.

CREATE DATABASE analytics;

-- shop -------------------------------------------------------------------
\connect shop

CREATE TABLE customers (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    email       text NOT NULL UNIQUE,
    full_name   text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE products (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku         text NOT NULL UNIQUE,
    name        text NOT NULL,
    price       numeric(10,2) NOT NULL CHECK (price >= 0)
);

CREATE TABLE orders (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id bigint NOT NULL REFERENCES customers(id),
    status      text NOT NULL,
    created_at  timestamptz NOT NULL
);

CREATE TABLE order_items (
    order_id    bigint NOT NULL REFERENCES orders(id),
    product_id  bigint NOT NULL REFERENCES products(id),
    quantity    int NOT NULL CHECK (quantity > 0),
    PRIMARY KEY (order_id, product_id)
);

INSERT INTO customers (email, full_name, created_at)
SELECT 'customer' || g || '@example.com', 'Customer ' || g, now() - (g || ' hours')::interval
FROM generate_series(1, 5000) g;

INSERT INTO products (sku, name, price)
SELECT 'SKU-' || lpad(g::text, 5, '0'), 'Product ' || g, round((random() * 200 + 1)::numeric, 2)
FROM generate_series(1, 400) g;

INSERT INTO orders (customer_id, status, created_at)
SELECT 1 + (g % 5000),
       (ARRAY['paid', 'shipped', 'delivered', 'refunded'])[1 + g % 4],
       now() - (g || ' minutes')::interval
FROM generate_series(1, 20000) g;

INSERT INTO order_items (order_id, product_id, quantity)
SELECT o.id, 1 + ((o.id + k * 137) % 400), 1 + (o.id + k) % 3
FROM orders o, generate_series(1, 3) k;

CREATE INDEX ON orders (customer_id);
CREATE INDEX ON orders (created_at);
ANALYZE;

-- analytics --------------------------------------------------------------
\connect analytics

CREATE TABLE page_views (
    id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    path      text NOT NULL,
    viewed_at timestamptz NOT NULL
);

INSERT INTO page_views (path, viewed_at)
SELECT (ARRAY['/', '/pricing', '/docs', '/blog', '/signup'])[1 + g % 5], now() - (g || ' seconds')::interval
FROM generate_series(1, 50000) g;

ANALYZE;
