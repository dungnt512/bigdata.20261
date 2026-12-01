SELECT publication_year, primary_topic_id, COUNT(*) AS publications FROM works GROUP BY publication_year, primary_topic_id;
