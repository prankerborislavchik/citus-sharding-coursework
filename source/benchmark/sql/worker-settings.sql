SELECT nodename,nodeport,success,result
FROM run_command_on_workers($cmd$
SELECT jsonb_build_object(
    'postgres',current_setting('server_version'),'database',current_database(),
    'database_bytes',pg_database_size(current_database()),
    'settings',(SELECT jsonb_object_agg(name,jsonb_build_object('setting',setting,'unit',unit,'source',source))
        FROM pg_settings WHERE name IN ('shared_buffers','work_mem','max_connections',
        'max_parallel_workers','max_parallel_workers_per_gather','max_worker_processes',
        'effective_cache_size','fsync','full_page_writes','synchronous_commit',
        'autovacuum','wal_level','max_wal_size','jit')))::text
$cmd$,false);
