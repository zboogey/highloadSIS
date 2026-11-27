SET LOCAL statement_timeout = 0;
SET LOCAL lock_timeout = '10s';

ALTER TABLE image_stats SET (fillfactor = 70);

CREATE TABLE IF NOT EXISTS image_tags (
  tag        TEXT        NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  image_id   BIGINT      NOT NULL,
  PRIMARY KEY (tag, created_at, image_id)
);

CREATE OR REPLACE FUNCTION images_sync_tags() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'UPDATE'
     AND OLD.status = NEW.status AND OLD.privacy = NEW.privacy
     AND OLD.tags = NEW.tags AND OLD.created_at = NEW.created_at THEN
    RETURN NULL;
  END IF;
  IF TG_OP <> 'INSERT' AND OLD.status = 'READY' AND OLD.privacy = 'PUBLIC' THEN
    DELETE FROM image_tags
     WHERE tag = ANY (OLD.tags) AND created_at = OLD.created_at AND image_id = OLD.image_id;
  END IF;
  IF TG_OP <> 'DELETE' AND NEW.status = 'READY' AND NEW.privacy = 'PUBLIC' THEN
    INSERT INTO image_tags (tag, created_at, image_id)
    SELECT DISTINCT t, NEW.created_at, NEW.image_id FROM unnest(NEW.tags) AS t
    ON CONFLICT DO NOTHING;
  END IF;
  RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER images_sync_tags
  AFTER INSERT OR DELETE OR UPDATE OF status, privacy, tags, created_at ON images
  FOR EACH ROW EXECUTE FUNCTION images_sync_tags();

INSERT INTO image_tags (tag, created_at, image_id)
SELECT DISTINCT t, i.created_at, i.image_id
  FROM images i, unnest(i.tags) AS t
 WHERE i.status = 'READY' AND i.privacy = 'PUBLIC'
ON CONFLICT DO NOTHING;

DROP INDEX IF EXISTS images_tags_gin;

CREATE OR REPLACE FUNCTION idem_expired_partitions(keep_days int DEFAULT 1)
RETURNS SETOF text LANGUAGE sql STABLE AS $$
  SELECT c.relname::text
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid
   WHERE i.inhparent = 'idempotency_keys'::regclass
     AND c.relname ~ '^idempotency_keys_p\d{8}$'
     AND to_date(right(c.relname, 8), 'YYYYMMDD') < (now() AT TIME ZONE 'UTC')::date - keep_days
   ORDER BY 1
$$;

CREATE OR REPLACE FUNCTION idem_maintain(keep_days int DEFAULT 1, ahead_days int DEFAULT 7, drop_expired boolean DEFAULT true)
RETURNS TABLE (action text, partition_name text) LANGUAGE plpgsql AS $$
DECLARE
  today date := (now() AT TIME ZONE 'UTC')::date;
  d date;
  pname text;
BEGIN
  FOR d IN SELECT generate_series(today - keep_days, today + ahead_days, interval '1 day')::date LOOP
    pname := 'idempotency_keys_p' || to_char(d, 'YYYYMMDD');
    IF to_regclass(pname) IS NULL THEN
      EXECUTE format(
        'CREATE TABLE %I PARTITION OF idempotency_keys FOR VALUES FROM (%L) TO (%L)',
        pname, (d::timestamp AT TIME ZONE 'UTC'), ((d + 1)::timestamp AT TIME ZONE 'UTC'));
      action := 'created'; partition_name := pname; RETURN NEXT;
    END IF;
  END LOOP;
  IF drop_expired THEN
    FOR pname IN SELECT idem_expired_partitions(keep_days) LOOP
      EXECUTE format('DROP TABLE %I', pname);
      action := 'dropped'; partition_name := pname; RETURN NEXT;
    END LOOP;
  END IF;
END $$;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_partitioned_table pt WHERE pt.partrelid = 'idempotency_keys'::regclass
  ) THEN
    ALTER TABLE idempotency_keys RENAME TO idempotency_keys_legacy;
    ALTER INDEX IF EXISTS idempotency_keys_pkey RENAME TO idempotency_keys_legacy_pkey;
    ALTER INDEX IF EXISTS idempotency_keys_created_idx RENAME TO idempotency_keys_legacy_created_idx;

    CREATE TABLE idempotency_keys (
      owner_id     BIGINT      NOT NULL,
      idem_key     VARCHAR(64) NOT NULL,
      method       TEXT        NOT NULL,
      request_hash BYTEA       NOT NULL,
      resource_id  BIGINT      NOT NULL,
      created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
      PRIMARY KEY (owner_id, idem_key, created_at)
    ) PARTITION BY RANGE (created_at);

    PERFORM idem_maintain();

    INSERT INTO idempotency_keys (owner_id, idem_key, method, request_hash, resource_id, created_at)
    SELECT owner_id, idem_key, method, request_hash, resource_id, created_at
      FROM idempotency_keys_legacy
     WHERE created_at > now() - interval '24 hours'
       AND resource_id <> 0;

    DROP TABLE idempotency_keys_legacy;
  END IF;
END $$;

ANALYZE image_tags;
