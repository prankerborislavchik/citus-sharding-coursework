\set ON_ERROR_STOP on
DO $check$
BEGIN
    IF (SELECT count(*) FROM pg_dist_node WHERE groupid > 0 AND isactive AND noderole = 'primary') <> 2 THEN
        RAISE EXCEPTION 'Expected exactly two active primary workers';
    END IF;
    IF (SELECT count(*) FROM pg_dist_shard WHERE logicalrelid = 'pilot.probe'::regclass) <> 16 THEN
        RAISE EXCEPTION 'Expected exactly 16 diagnostic shards';
    END IF;
    IF (SELECT count(DISTINCT n.nodename)
        FROM pg_dist_shard s
        JOIN pg_dist_placement p USING (shardid)
        JOIN pg_dist_node n USING (groupid)
        WHERE s.logicalrelid = 'pilot.probe'::regclass AND n.isactive AND n.groupid > 0) <> 2 THEN
        RAISE EXCEPTION 'Diagnostic shards must be placed on both workers';
    END IF;
    IF (SELECT count(*) FROM pilot.probe) <> 10000 THEN
        RAISE EXCEPTION 'Expected exactly 10000 diagnostic rows';
    END IF;
END
$check$;

SELECT nodeid, groupid, nodename, nodeport, isactive, noderole
FROM pg_dist_node ORDER BY nodeid;
SELECT n.nodename, count(*) AS diagnostic_shards
FROM pg_dist_shard s
JOIN pg_dist_placement p USING (shardid)
JOIN pg_dist_node n USING (groupid)
WHERE s.logicalrelid = 'pilot.probe'::regclass
GROUP BY n.nodename ORDER BY n.nodename;
SELECT current_setting('server_version') AS postgres, citus_version();
