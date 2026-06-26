-- A small amount of made-up data, so the app has something to show.
-- Run once on a new database, after megastore_complete_schema.sql.
-- (That file already adds the categories, warehouses and stores.)

INSERT INTO products (product_sku, product_name, brand, category_id, base_price)
SELECT 'SKU-' || lpad(n::text, 4, '0'),
       (ARRAY['Wireless Earbuds', 'Smart Watch', 'Cotton T-Shirt', 'Running Shoes',
              'Basmati Rice 5kg', 'Olive Oil 1L', 'Office Chair', 'Yoga Mat',
              'Mystery Novel', 'LED Desk Lamp', 'Phone Charger', 'Water Bottle'])[n],
       'MegaBrand', 1 + (n % 6),
       (ARRAY[2499, 5999, 499, 3499, 649, 899, 7999, 999, 399, 1299, 799, 349])[n]
FROM generate_series(1, 12) AS n;

INSERT INTO customers (customer_number, first_name, last_name, email, loyalty_tier)
SELECT 'CUST-' || lpad(n::text, 4, '0'),
       (ARRAY['Asha', 'Ravi', 'Meena', 'Arjun', 'Divya', 'Karan', 'Neha', 'Imran'])[1 + (n % 8)],
       'Sample', 'customer' || n || '@example.com',
       (ARRAY['BRONZE', 'SILVER', 'GOLD', 'PLATINUM'])[1 + (n % 4)]
FROM generate_series(1, 20) AS n;

-- every product in every warehouse; a few are nearly out of stock
INSERT INTO inventory (product_id, warehouse_id, quantity_on_hand, quantity_allocated)
SELECT p.product_id, w.warehouse_id,
       CASE WHEN (p.product_id + w.warehouse_id) % 7 = 0 THEN 3
            ELSE 40 + (p.product_id * 13 + w.warehouse_id * 7) % 60 END,
       1
FROM products p CROSS JOIN warehouses w;

-- 120 orders, one a minute over the last two hours; one in fifteen was sent back
INSERT INTO orders (order_number, customer_id, store_id, order_status, channel, subtotal,
                    total_amount, order_date, created_at, updated_at)
SELECT 'ORD-' || lpad(n::text, 5, '0'), 1 + (n % 20), 1 + (n % 7),
       CASE WHEN n % 15 = 0 THEN 'RETURNED' ELSE 'CONFIRMED' END,
       CASE WHEN n % 7 = 6 OR n % 4 = 0 THEN 'ONLINE' ELSE 'IN_STORE' END,
       amount, amount, at, at, at
FROM (SELECT n, 500 + (n * 137) % 4000 AS amount,
             LOCALTIMESTAMP - make_interval(mins => 120 - n) AS at
      FROM generate_series(1, 120) AS n) AS sample;

INSERT INTO order_items (order_id, product_id, product_sku, product_name, unit_price, quantity)
SELECT o.order_id, p.product_id, p.product_sku, p.product_name, p.base_price, 1 + o.order_id % 3
FROM orders o JOIN products p ON p.product_id = 1 + o.order_id % 12;

-- one order in six has not been paid for
INSERT INTO payments (order_id, payment_method, payment_status, amount, created_at)
SELECT order_id, 'UPI', 'SUCCESS', total_amount, created_at + INTERVAL '1 minute'
FROM orders WHERE order_id % 6 <> 0;

INSERT INTO returns (order_id, customer_id, return_number, return_reason, return_type,
                     total_refund_amount, requested_at)
SELECT order_id, customer_id, 'RET-' || lpad(order_id::text, 5, '0'), 'Changed my mind',
       'REFUND', total_amount, order_date + INTERVAL '5 minutes'
FROM orders WHERE order_status = 'RETURNED';
