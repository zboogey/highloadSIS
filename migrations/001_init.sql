-- SIS #1 Entity Model -> PostgreSQL schema (SIS #3 will tune it further).
DO $$ BEGIN
  CREATE TYPE image_status AS ENUM ('PENDING','PROCESSING','READY','FAILED','DELETED','EXPIRED');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN
  CREATE TYPE image_privacy AS ENUM ('PUBLIC','UNLISTED','PRIVATE');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

CREATE TABLE IF NOT EXISTS albums (
  album_id       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  owner_id       BIGINT       NOT NULL,
  title          VARCHAR(200) NOT NULL,
  cover_image_id BIGINT,
  created_at     TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS images (
  image_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  public_id    CHAR(10)       NOT NULL UNIQUE,         -- random base62, share link
  owner_id     BIGINT         NOT NULL,
  album_id     BIGINT,
  status       image_status   NOT NULL DEFAULT 'PENDING',
  privacy      image_privacy  NOT NULL DEFAULT 'PUBLIC',
  title        VARCHAR(200)   NOT NULL DEFAULT '',
  description  VARCHAR(2000)  NOT NULL DEFAULT '',
  tags         TEXT[]         NOT NULL DEFAULT '{}',
  size_bytes   BIGINT         NOT NULL DEFAULT 0,
  width        INT            NOT NULL DEFAULT 0,
  height       INT            NOT NULL DEFAULT 0,
  sha256       BYTEA,
  content_type VARCHAR(50)    NOT NULL DEFAULT '',
  storage_key  TEXT           NOT NULL,
  variants     JSONB          NOT NULL DEFAULT '[]',
  version      BIGINT         NOT NULL DEFAULT 1,       -- If-Match / ETag
  created_at   TIMESTAMPTZ    NOT NULL DEFAULT now(),
  updated_at   TIMESTAMPTZ    NOT NULL DEFAULT now()
);

-- FR4: list user images (keyset pagination)
CREATE INDEX IF NOT EXISTS images_owner_created_idx
  ON images (owner_id, created_at DESC, image_id DESC) WHERE status <> 'DELETED';
-- FR5: browse by tag
CREATE INDEX IF NOT EXISTS images_tags_gin ON images USING GIN (tags);
-- GC of PENDING > 24h
CREATE INDEX IF NOT EXISTS images_pending_idx ON images (created_at) WHERE status = 'PENDING';

-- FR6: view counter (eventual, flushed from Redis every minute)
CREATE TABLE IF NOT EXISTS image_stats (
  image_id   BIGINT PRIMARY KEY REFERENCES images(image_id),
  view_count BIGINT NOT NULL DEFAULT 0
);

-- SIS #2: idempotency keys, written in the SAME transaction as the mutation.
CREATE TABLE IF NOT EXISTS idempotency_keys (
  owner_id     BIGINT      NOT NULL,
  idem_key     VARCHAR(64) NOT NULL,
  method       TEXT        NOT NULL,
  request_hash BYTEA       NOT NULL,
  resource_id  BIGINT      NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (owner_id, idem_key)
);
CREATE INDEX IF NOT EXISTS idempotency_keys_created_idx ON idempotency_keys (created_at); -- TTL 24h purge
