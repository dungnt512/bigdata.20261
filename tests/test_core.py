import gzip
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from ingest.download import download
from ingest.subset import select_partitions
from etl.normalize import normalize_work, oa_id
from etl.local_demo import build


class CoreTests(unittest.TestCase):
    def test_selection_independent_of_listing_order_and_budget(self):
        sizes = {str(i): 40 for i in range(20)}
        first = select_partitions(list(sizes), 42, 0.0000002, sizes)
        self.assertEqual(first, select_partitions(list(reversed(sizes)), 42, 0.0000002, sizes))
        self.assertEqual(len(first), len(set(first)))
        self.assertLessEqual(sum(sizes[k] for k in first), 200)
        self.assertEqual(select_partitions([], 1, 1, {}), [])
        with self.assertRaises(ValueError):
            select_partitions([], 1, -1, {})

    def test_strict_typed_ids_and_missing_affiliation(self):
        self.assertEqual(oa_id('https://openalex.org/W42','W'),'W42')
        for value in (None, 'wrong42', 'https://openalex.org/A42', 'W0'):
            self.assertIsNone(oa_id(value,'W'))
        work, authors, affiliations, _, _ = normalize_work({'id':'W1','authorships':[{'author':{'id':'A1'},'institutions':[]}]})
        self.assertEqual(authors, [('W1','A1')])
        self.assertEqual(affiliations, [])
        self.assertIsNone(work['source_id'])

    def test_rebuild_dedup_closure_and_collaboration_grain(self):
        records = [json.loads(line) for line in Path('tests/fixtures/works.jsonl').read_text().splitlines()]
        with sqlite3.connect(':memory:') as connection:
            report = build(records, connection)
            self.assertEqual(report['works'], 2)
            self.assertEqual(report['rejected'], 1)
            self.assertEqual(report['citation_closure'], 0.5)
            self.assertEqual(build(list(reversed(records)),connection), report)
            self.assertEqual(connection.execute('SELECT cited_by_count FROM works WHERE work_id="W1"').fetchone()[0],12)
            pairs = connection.execute(Path('analytics/sql/04_collaboration.sql').read_text()).fetchall()
            self.assertEqual(pairs,[('I1','I2',1)])
            connection.execute("CREATE TABLE institutions(institution_id TEXT PRIMARY KEY,country_code TEXT)")
            connection.executemany("INSERT INTO institutions VALUES (?,?)", [('I1','VN'),('I2','US')])
            connection.execute("CREATE TABLE topics(topic_id TEXT PRIMARY KEY,field_name TEXT)")
            connection.execute("INSERT INTO topics VALUES ('T1','Computer Science')")
            self.assertEqual(connection.execute(Path('analytics/sql/08_international.sql').read_text()).fetchall(),[(2023,1)])
            self.assertEqual(connection.execute(Path('analytics/sql/07_country_field.sql').read_text()).fetchall(),[(2023,'US','Computer Science',1),(2023,'VN','Computer Science',1)])
            for query in Path('analytics/sql').glob('*.sql'):
                connection.execute(query.read_text()).fetchall()

    def test_download_integrity_skip_and_failure_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            source=root/'source.gz'; source.write_bytes(gzip.compress(b'{"id":"W1"}\n'))
            sha=hashlib.sha256(source.read_bytes()).hexdigest()
            dest=root/'raw'/'part.gz'
            self.assertEqual(download(source.as_uri(),dest,source.stat().st_size,sha),'downloaded')
            self.assertEqual(download(source.as_uri(),dest,source.stat().st_size,sha),'skipped')
            bad=root/'raw'/'bad.gz'
            with self.assertRaises(ValueError):
                download(source.as_uri(),bad,source.stat().st_size,'0'*64)
            self.assertFalse(bad.exists())
            self.assertEqual(list(bad.parent.glob('*.part')),[])
            dest.write_bytes(b'corrupt')
            with self.assertRaises(ValueError):
                download(source.as_uri(),dest,source.stat().st_size,sha)


if __name__ == '__main__':
    unittest.main()
