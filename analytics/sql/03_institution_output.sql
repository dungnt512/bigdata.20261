-- Full counting; deduplicate authors within each institution/work first.
WITH wi AS (SELECT DISTINCT work_id, institution_id FROM work_author_institutions)
SELECT w.publication_year, wi.institution_id, COUNT(*) AS publications
FROM works w JOIN wi ON w.work_id=wi.work_id WHERE w.publication_year IS NOT NULL GROUP BY w.publication_year, wi.institution_id;
