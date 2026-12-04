SELECT publication_year, COUNT(*) AS total_works, COUNT(is_oa) AS known_oa_works,
 SUM(CASE WHEN is_oa THEN 1 ELSE 0 END) AS oa_works,
 1.0*SUM(CASE WHEN is_oa THEN 1 ELSE 0 END)/NULLIF(COUNT(is_oa),0) AS oa_share_known
FROM works WHERE publication_year IS NOT NULL GROUP BY publication_year;
