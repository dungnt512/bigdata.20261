SELECT publication_year, primary_topic_id, COUNT(*) AS publications FROM works WHERE publication_year IS NOT NULL GROUP BY publication_year, primary_topic_id;
