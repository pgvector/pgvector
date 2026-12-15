-- each value is large enough to be stored out of line with any block size
CREATE TABLE t (id int, val vector(2100), half halfvec(4200), sparse sparsevec(1100));
INSERT INTO t SELECT i, ARRAY(SELECT i + n FROM generate_series(1, 2100) n), ARRAY(SELECT i + n % 100 FROM generate_series(1, 4200) n), ARRAY(SELECT i + n FROM generate_series(1, 1100) n)::vector::sparsevec FROM generate_series(1, 3) i;

-- distances when both arguments are toasted and change between calls
SELECT bool_and(a.val <-> b.val = a.val::text::vector <-> b.val::text::vector AND a.val <#> b.val = a.val::text::vector <#> b.val::text::vector) FROM t a CROSS JOIN t b;
SELECT bool_and(a.half <=> b.half = a.half::text::halfvec <=> b.half::text::halfvec AND a.half <+> b.half = a.half::text::halfvec <+> b.half::text::halfvec) FROM t a CROSS JOIN t b;
SELECT bool_and(a.sparse <-> b.sparse = a.sparse::text::sparsevec <-> b.sparse::text::sparsevec AND a.sparse <#> b.sparse = a.sparse::text::sparsevec <#> b.sparse::text::sparsevec) FROM t a CROSS JOIN t b;

-- a toasted query vector should be fetched once, not once per row
CREATE TABLE items (val vector(2100));
INSERT INTO items SELECT ARRAY(SELECT i * n FROM generate_series(1, 2100) n) FROM generate_series(1, 100) i;

CREATE FUNCTION shared_blocks(query text) RETURNS bigint AS $$
DECLARE
	plan json;
BEGIN
	EXECUTE 'EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' || query INTO plan;
	RETURN (plan->0->'Plan'->>'Shared Hit Blocks')::bigint + (plan->0->'Plan'->>'Shared Read Blocks')::bigint;
END
$$ LANGUAGE plpgsql;

SET max_parallel_workers_per_gather = 0;
-- refetching once per row would add at least 100 blocks
SELECT shared_blocks('SELECT * FROM items ORDER BY val <-> (SELECT val FROM t WHERE id = 1) LIMIT 5') - shared_blocks('SELECT * FROM items ORDER BY val <-> (SELECT val::text::vector FROM t WHERE id = 1) LIMIT 5') < 100;
RESET max_parallel_workers_per_gather;

DROP FUNCTION shared_blocks;
DROP TABLE items;
DROP TABLE t;
