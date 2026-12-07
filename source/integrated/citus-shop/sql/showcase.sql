-- DBeaver: citus_pilot at 127.0.0.1:56432. Execute one selected block at a time.
-- 1. Distribution and colocation of the application tables.
SELECT table_name, citus_table_type, distribution_column, colocation_id, shard_count
FROM citus_tables
WHERE table_name::text LIKE 'shop.%'
ORDER BY table_name::text;

-- 2. The original baseline remains ordinary PostgreSQL tables.
SELECT c.relname AS table_name,
       CASE WHEN p.logicalrelid IS NULL THEN 'ordinary' ELSE 'Citus-managed' END AS storage
FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
LEFT JOIN pg_dist_partition p ON p.logicalrelid=c.oid
WHERE n.nspname='baseline' AND c.relkind='r'
ORDER BY c.relname;

-- 3. Read the latest order of store 1, including the saved price and total.
-- After the browser demo, replace the subquery with its UUID for an exact replay.
SELECT o.store_id, o.order_id, c.name AS customer,
       i.line_no, i.title, i.quantity, i.unit_price,
       i.quantity*i.unit_price AS line_total,
       sum(i.quantity*i.unit_price) OVER () AS order_total
FROM shop.orders o JOIN shop.customers c USING (store_id,customer_id)
JOIN shop.order_items i USING (store_id,order_id)
WHERE o.store_id=1 AND o.order_id=(
    SELECT order_id FROM shop.orders WHERE store_id=1
    ORDER BY created_at DESC,order_id LIMIT 1)
ORDER BY i.line_no;

-- 4. Independent aggregation: count each order once.
WITH per_order AS (
    SELECT store_id,order_id,sum(quantity*unit_price) AS total
    FROM shop.order_items GROUP BY store_id,order_id
)
SELECT store_id,count(*) AS orders,sum(total) AS revenue,
       round(avg(total),2) AS average_order
FROM per_order GROUP BY store_id ORDER BY store_id;

-- 5. Physical shard placements and reference copies.
SELECT n.nodename AS worker,c.relname AS table_name,
       count(*) AS placements
FROM pg_dist_placement p JOIN pg_dist_shard s USING (shardid)
JOIN pg_dist_node n USING (groupid)
JOIN pg_class c ON c.oid=s.logicalrelid
JOIN pg_namespace ns ON ns.oid=c.relnamespace
WHERE ns.nspname='shop' AND n.noderole='primary'
GROUP BY n.nodename,c.relname ORDER BY c.relname,n.nodename;

-- 6. Real execution: a colocated one-store join versus all stores.
EXPLAIN (ANALYZE,VERBOSE,COSTS OFF)
SELECT o.store_id,count(DISTINCT o.order_id) AS orders,
       sum(i.quantity*i.unit_price) AS revenue
FROM shop.orders o JOIN shop.order_items i USING (store_id,order_id)
WHERE o.store_id=1 GROUP BY o.store_id;

EXPLAIN (ANALYZE,VERBOSE,COSTS OFF)
SELECT o.store_id,count(DISTINCT o.order_id) AS orders,
       sum(i.quantity*i.unit_price) AS revenue
FROM shop.orders o JOIN shop.order_items i USING (store_id,order_id)
GROUP BY o.store_id;

-- 7. Constraints enforced by PostgreSQL/Citus, including cross-store FK boundaries.
SELECT conrelid::regclass AS table_name,conname,
       pg_get_constraintdef(oid) AS definition,convalidated
FROM pg_constraint WHERE connamespace='shop'::regnamespace
ORDER BY conrelid::regclass::text,conname;
