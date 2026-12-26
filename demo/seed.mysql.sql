-- Fake data for the demo. Generated, so there is nothing real in it.

CREATE USER backup_user@'%' IDENTIFIED BY 'demo-backup-password';
GRANT SELECT, SHOW VIEW, TRIGGER, EVENT ON *.* TO backup_user@'%';
GRANT RELOAD, REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO backup_user@'%';  -- for binlog
GRANT PROCESS, BACKUP_ADMIN ON *.* TO backup_user@'%';  -- for physical

SET SESSION cte_max_recursion_depth = 100000;

-- shop -------------------------------------------------------------------
CREATE DATABASE shop;
USE shop;

CREATE TABLE customers (
    id          bigint AUTO_INCREMENT PRIMARY KEY,
    email       varchar(200) NOT NULL UNIQUE,
    full_name   varchar(200) NOT NULL,
    created_at  timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE products (
    id          bigint AUTO_INCREMENT PRIMARY KEY,
    sku         varchar(20) NOT NULL UNIQUE,
    name        varchar(200) NOT NULL,
    price       decimal(10,2) NOT NULL CHECK (price >= 0)
);

CREATE TABLE orders (
    id          bigint AUTO_INCREMENT PRIMARY KEY,
    customer_id bigint NOT NULL,
    status      enum('paid', 'shipped', 'delivered', 'refunded') NOT NULL,
    created_at  timestamp NOT NULL,
    KEY (created_at),
    FOREIGN KEY (customer_id) REFERENCES customers (id)
);

CREATE TABLE order_items (
    order_id    bigint NOT NULL,
    product_id  bigint NOT NULL,
    quantity    int NOT NULL CHECK (quantity > 0),
    PRIMARY KEY (order_id, product_id),
    FOREIGN KEY (order_id) REFERENCES orders (id),
    FOREIGN KEY (product_id) REFERENCES products (id)
);

INSERT INTO customers (email, full_name, created_at)
WITH RECURSIVE g (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 5000)
SELECT CONCAT('customer', n, '@example.com'), CONCAT('Customer ', n), NOW() - INTERVAL n HOUR FROM g;

INSERT INTO products (sku, name, price)
WITH RECURSIVE g (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 400)
SELECT CONCAT('SKU-', LPAD(n, 5, '0')), CONCAT('Product ', n), ROUND(RAND() * 200 + 1, 2) FROM g;

INSERT INTO orders (id, customer_id, status, created_at)
WITH RECURSIVE g (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 20000)
SELECT n, 1 + n % 5000, ELT(1 + n % 4, 'paid', 'shipped', 'delivered', 'refunded'),
       NOW() - INTERVAL n MINUTE FROM g;

INSERT INTO order_items (order_id, product_id, quantity)
SELECT o.id, 1 + (o.id + k.n * 137) % 400, 1 + (o.id + k.n) % 3
FROM orders o JOIN (SELECT 1 AS n UNION SELECT 2 UNION SELECT 3) k;

CREATE VIEW open_orders AS SELECT id, customer_id FROM orders WHERE status = 'paid';

CREATE FUNCTION order_total(wanted bigint) RETURNS decimal(12,2) READS SQL DATA
RETURN (SELECT SUM(p.price * i.quantity) FROM order_items i
        JOIN products p ON p.id = i.product_id WHERE i.order_id = wanted);

-- analytics --------------------------------------------------------------
CREATE DATABASE analytics;
USE analytics;

CREATE TABLE page_views (
    id        bigint AUTO_INCREMENT PRIMARY KEY,
    path      varchar(100) NOT NULL,
    viewed_at timestamp NOT NULL
);

INSERT INTO page_views (path, viewed_at)
WITH RECURSIVE g (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 50000)
SELECT ELT(1 + n % 5, '/', '/pricing', '/docs', '/blog', '/signup'), NOW() - INTERVAL n SECOND FROM g;
