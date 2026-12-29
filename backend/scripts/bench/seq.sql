-- Dense integer sequence used by every other fixture statement.
--
-- A cross join of six 10-row digit tables produces exactly 1e6 distinct values, after
-- which bench-seed.sh doubles the table until it covers @orders (see the loop there).
-- Generating ids arithmetically rather than with RAND() keeps the fixture reproducible:
-- two runs a week apart produce byte-identical rows, which is what makes "same dataset
-- size in every run" a checkable claim instead of an intention.
DROP TABLE IF EXISTS bench_seq;
DROP TABLE IF EXISTS bench_d;

CREATE TABLE bench_d (i INT NOT NULL PRIMARY KEY) ENGINE=InnoDB;
INSERT INTO bench_d VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);

CREATE TABLE bench_seq (n INT UNSIGNED NOT NULL PRIMARY KEY) ENGINE=InnoDB;
INSERT INTO bench_seq(n)
SELECT a.i*100000 + b.i*10000 + c.i*1000 + d.i*100 + e.i*10 + f.i + 1
FROM bench_d a, bench_d b, bench_d c, bench_d d, bench_d e, bench_d f;
