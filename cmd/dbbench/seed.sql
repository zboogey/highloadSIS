SET statement_timeout = 0;
SELECT setseed(0.42);

CREATE TEMP TABLE vocab AS
SELECT i AS idx, w AS tag
FROM unnest(ARRAY[
 'nature','city','cats','food','travel','art','night','mountains','street','portrait',
 'almaty','sunset','sea','dogs','architecture','winter','summer','flowers','cars','music',
 'people','sky','forest','beach','snow','macro','bw','film','drone','sport',
 'coffee','books','kids','wedding','fashion','abstract','minimal','retro','neon','rain'
]) WITH ORDINALITY AS v(w, i);
INSERT INTO vocab SELECT 40 + g, 'tag' || g FROM generate_series(1, 260) g;

INSERT INTO images (public_id, owner_id, album_id, status, privacy, title, description, tags,
                    size_bytes, width, height, sha256, content_type, storage_key, variants, version, created_at, updated_at)
SELECT
  'p' || lpad(g::text, 9, '0'),
  o.owner,
  NULL,
  (CASE WHEN r1 < 0.92 THEN 'READY' WHEN r1 < 0.94 THEN 'PENDING' WHEN r1 < 0.96 THEN 'PROCESSING'
        WHEN r1 < 0.99 THEN 'DELETED' ELSE 'FAILED' END)::image_status,
  (CASE WHEN r2 < 0.80 THEN 'PUBLIC' WHEN r2 < 0.90 THEN 'UNLISTED' ELSE 'PRIVATE' END)::image_privacy,
  'Photo #' || g || ' from user ' || o.owner,
  'Shot on a phone, golden hour, edited in Lightroom. ' || repeat('Mountains and city lights. ', 1 + (g % 5)),
  t.tags,
  500000 + (g::bigint * 7919) % 4000000,
  4032, 3024,
  decode(md5(g::text) || md5((g + 1)::text), 'hex'),
  'image/jpeg',
  'u/' || o.owner || '/p' || lpad(g::text, 9, '0'),
  jsonb_build_array(
    jsonb_build_object('name','thumb','url','https://cdn.imagehost.example/u/' || o.owner || '/' || g || '/thumb','width',256,'height',256),
    jsonb_build_object('name','medium','url','https://cdn.imagehost.example/u/' || o.owner || '/' || g || '/medium','width',1024,'height',768),
    jsonb_build_object('name','original','url','https://cdn.imagehost.example/u/' || o.owner || '/' || g || '/original','width',4032,'height',3024)),
  1,
  now() - (({{rows}} - g) * interval '30 seconds'),
  now() - (({{rows}} - g) * interval '30 seconds')
FROM generate_series(1, {{rows}}) g
CROSS JOIN LATERAL (SELECT random() AS r1, random() AS r2, g AS gg) r
CROSS JOIN LATERAL (SELECT 1 + floor({{users}} * power(random(), 3))::bigint AS owner, g AS gg) o
CROSS JOIN LATERAL (
  SELECT coalesce(array_agg(DISTINCT v.tag), '{}') AS tags
  FROM (SELECT 1 + floor(300 * power(random(), 2.5))::int AS idx FROM generate_series(1, 1 + (g % 4)) k) x
  JOIN vocab v ON v.idx = x.idx
) t;

INSERT INTO image_stats (image_id, view_count)
SELECT image_id, floor(1000 * power(random(), 4))::bigint FROM images;

