SELECT intDiv(ts,5)*5 AS start, sensor, count() AS n,
       round(avg(c),2) AS mean_c, min(c) AS low_c, max(c) AS high_c,
       argMax(c,ts) AS last_c
FROM readings GROUP BY start,sensor ORDER BY start,sensor
