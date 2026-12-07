\set ON_ERROR_STOP on
-- Image initialization owns CREATE EXTENSION; wait for the TCP healthcheck first.
SELECT citus_set_coordinator_host('coordinator', 5432);
SELECT citus_add_node('worker-1', 5432)
WHERE NOT EXISTS (SELECT 1 FROM pg_dist_node WHERE nodename = 'worker-1' AND nodeport = 5432);
SELECT citus_add_node('worker-2', 5432)
WHERE NOT EXISTS (SELECT 1 FROM pg_dist_node WHERE nodename = 'worker-2' AND nodeport = 5432);

CREATE SCHEMA IF NOT EXISTS pilot;
CREATE TABLE IF NOT EXISTS pilot.probe (
    store_id integer NOT NULL,
    sample_id bigint NOT NULL,
    amount_cents integer NOT NULL,
    payload text NOT NULL,
    PRIMARY KEY (store_id, sample_id)
);
SET citus.shard_count = 16;
SELECT create_distributed_table('pilot.probe', 'store_id')
WHERE NOT EXISTS (SELECT 1 FROM pg_dist_partition WHERE logicalrelid = 'pilot.probe'::regclass);

-- This is a diagnostic fixture, not the eventual shop schema.
INSERT INTO pilot.probe (store_id, sample_id, amount_cents, payload)
SELECT ((g - 1) % 100) + 1, g, (g * 37) % 100000, md5(g::text)
FROM generate_series(1, 10000) AS series(g)
ON CONFLICT (store_id, sample_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS pilot.persistence_probe (
    store_id integer NOT NULL,
    probe_name text NOT NULL,
    nonce text NOT NULL,
    PRIMARY KEY (store_id, probe_name)
);
SELECT create_distributed_table('pilot.persistence_probe', 'store_id', colocate_with => 'pilot.probe')
WHERE NOT EXISTS (SELECT 1 FROM pg_dist_partition WHERE logicalrelid = 'pilot.persistence_probe'::regclass);
ANALYZE pilot.probe;
