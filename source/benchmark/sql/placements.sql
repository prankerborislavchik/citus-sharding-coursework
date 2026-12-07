SELECT p.logicalrelid::text AS logical_table,p.partmethod,
       x.nodename,x.nodeport,x.shardid,x.success,x.result
FROM pg_dist_partition p
CROSS JOIN LATERAL run_command_on_placements(p.logicalrelid,
$cmd$
SELECT jsonb_build_object(
    'physical_relation',c.oid::regclass::text,
    'relation_bytes',pg_relation_size(c.oid),'table_bytes',pg_table_size(c.oid),
    'indexes_bytes',pg_indexes_size(c.oid),'total_bytes',pg_total_relation_size(c.oid),
    'indexes',COALESCE((SELECT jsonb_agg(jsonb_build_object(
        'name',ix.oid::regclass::text,'definition',pg_get_indexdef(i.indexrelid),
        'main_bytes',pg_relation_size(i.indexrelid),'total_bytes',pg_total_relation_size(i.indexrelid),
        'valid',i.indisvalid,'ready',i.indisready) ORDER BY ix.relname)
        FROM pg_index i JOIN pg_class ix ON ix.oid=i.indexrelid WHERE i.indrelid=c.oid),'[]'::jsonb))::text
FROM pg_class c WHERE c.oid=%L::regclass
$cmd$,false) x
WHERE p.logicalrelid::text LIKE 'shop.%'
ORDER BY logical_table,x.nodename,x.shardid;
