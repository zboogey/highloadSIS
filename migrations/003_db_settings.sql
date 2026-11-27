DO $$
BEGIN
  EXECUTE format('ALTER DATABASE %I SET jit = off', current_database());
  EXECUTE format('ALTER DATABASE %I SET random_page_cost = 1.1', current_database());
  EXECUTE format('ALTER DATABASE %I SET effective_io_concurrency = 200', current_database());
  EXECUTE format('ALTER DATABASE %I SET work_mem = %L', current_database(), '16MB');
END $$;

ALTER TABLE image_stats SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.05);
ALTER TABLE image_tags SET (autovacuum_vacuum_scale_factor = 0.05);
