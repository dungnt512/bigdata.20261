-- Require consecutive years and a minimum baseline; threshold 100 is a study choice.
WITH counts AS (SELECT publication_year, primary_topic_id, COUNT(*) AS n FROM works
 WHERE publication_year IS NOT NULL AND primary_topic_id IS NOT NULL GROUP BY publication_year, primary_topic_id)
SELECT c.publication_year, c.primary_topic_id, c.n, p.n AS previous_n,
 1.0*(c.n-p.n)/p.n AS growth
FROM counts c JOIN counts p ON c.primary_topic_id=p.primary_topic_id
 AND c.publication_year=p.publication_year+1 WHERE p.n>=100;
