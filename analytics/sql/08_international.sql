WITH countries AS (
 SELECT a.work_id, COUNT(DISTINCT i.country_code) AS n
 FROM work_author_institutions a JOIN institutions i ON a.institution_id=i.institution_id
 GROUP BY a.work_id
)
SELECT w.publication_year, COUNT(*) AS internationally_collaborative_works
FROM works w JOIN countries c ON w.work_id=c.work_id WHERE c.n>=2 AND w.publication_year IS NOT NULL
GROUP BY w.publication_year;
