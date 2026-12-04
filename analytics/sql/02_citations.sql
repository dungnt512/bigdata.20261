SELECT publication_year,
 CASE WHEN cited_by_count IS NULL THEN 'unknown' WHEN cited_by_count=0 THEN '0'
 WHEN cited_by_count < 10 THEN '1-9' WHEN cited_by_count < 100 THEN '10-99' ELSE '100+' END AS citation_band,
 COUNT(*) AS works FROM works WHERE publication_year IS NOT NULL GROUP BY publication_year,
 CASE WHEN cited_by_count IS NULL THEN 'unknown' WHEN cited_by_count=0 THEN '0'
 WHEN cited_by_count < 10 THEN '1-9' WHEN cited_by_count < 100 THEN '10-99' ELSE '100+' END;
