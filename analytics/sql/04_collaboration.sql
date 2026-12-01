-- One contribution per work and unordered institution pair.
WITH wi AS (SELECT DISTINCT work_id, institution_id FROM work_author_institutions)
SELECT a.institution_id AS institution_a, b.institution_id AS institution_b, COUNT(*) AS shared_works
FROM wi a JOIN wi b ON a.work_id=b.work_id AND a.institution_id < b.institution_id
GROUP BY a.institution_id, b.institution_id;
