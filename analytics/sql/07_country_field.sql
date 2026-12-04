-- Actual multi-table analytical join. Full counting per work/country/primary-topic.
WITH wc AS (
 SELECT DISTINCT a.work_id, i.country_code
 FROM work_author_institutions a JOIN institutions i ON a.institution_id=i.institution_id
 WHERE i.country_code IS NOT NULL
)
SELECT w.publication_year, wc.country_code, t.field_name, COUNT(*) AS publications
FROM works w JOIN wc ON w.work_id=wc.work_id
JOIN topics t ON w.primary_topic_id=t.topic_id
WHERE w.publication_year IS NOT NULL GROUP BY w.publication_year, wc.country_code, t.field_name;
