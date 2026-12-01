import gzip
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from botocore.exceptions import ClientError
from ingest.download import stage_object
from ingest.lock import build
from ingest.run import ingest_object, source_fingerprint


class RealIngestionTests(unittest.TestCase):
    def test_hash_free_stage_counts_crc_and_failure_cleanup(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            source = root/'source.gz'
            source.write_bytes(gzip.compress(b'{"id":"W1"}\n{"id":"W2"}\n', mtime=0))
            output = root/'raw.gz'
            result = stage_object(source.as_uri(), output, source.stat().st_size, record_count=2)
            self.assertEqual(result['sha256'], hashlib.sha256(source.read_bytes()).hexdigest())
            with self.assertRaises(ValueError):
                stage_object(source.as_uri(), root/'bad.gz', source.stat().st_size, record_count=3)
            self.assertFalse((root/'bad.gz').exists())
            corrupt = bytearray(source.read_bytes()); corrupt[-8] ^= 1
            source.write_bytes(corrupt)
            with self.assertRaises((OSError, EOFError)):
                stage_object(source.as_uri(), root/'crc.gz', len(corrupt), record_count=2)
            self.assertFalse((root/'crc.gz').exists())
            self.assertEqual(list(root.glob('*.part')), [])

    def test_restart_does_not_get_source_again(self):
        obj = {'entity':'works', 'key':'works/part.gz', 'url':'https://example.invalid/part.gz',
               'size':100, 'record_count':2}
        client = Mock()
        client.head_object.return_value = {'ContentLength':100, 'Metadata':{
            'sha256':'a'*64, 'record_count':'2', 'source_fingerprint':source_fingerprint(obj)}}
        with patch('ingest.run.stage_object') as stage:
            completed, status = ingest_object(client, 'raw', obj, 'unused-staging')
            self.assertEqual(status, 'skipped')
            self.assertEqual(completed['sha256'], 'a'*64)
            stage.assert_not_called()
            client.put_object.assert_not_called()

    def test_first_get_adds_hash_and_preserves_source_identity(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            source = root/'source.gz'; source.write_bytes(gzip.compress(b'{}\n', mtime=0))
            obj = {'entity':'works','key':'works/part.gz','url':source.as_uri(),'size':source.stat().st_size,'record_count':1}
            client = Mock()
            missing = ClientError({'Error':{'Code':'404'}}, 'HeadObject')
            actual_hash = hashlib.sha256(source.read_bytes()).hexdigest()
            head = {'ContentLength':obj['size'],'Metadata':{'sha256':actual_hash,'record_count':'1',
                     'source_fingerprint':source_fingerprint(obj)}}
            client.head_object.side_effect = [missing, missing, head]
            complete, status = ingest_object(client, 'raw', obj, root/'staging')
            self.assertEqual(status, 'uploaded')
            self.assertEqual(complete['sha256'], actual_hash)
            self.assertEqual(source_fingerprint(complete), source_fingerprint(obj))
            self.assertFalse((root/'staging'/obj['key']).exists())

    def test_public_manifest_shape_selection_and_total_budget(self):
        docs = {entity:{'date':'2026-10-14','files':[
                {'url':f's3://openalex/data/jsonl/{entity}/updated_date=2026-10-14/part_0000.gz',
                 'meta':{'content_length':100,'record_count':2}}]}
                for entity in ('works','institutions','topics')}
        locked = build(docs, 0.0000001, 0.000001, 42)
        self.assertEqual(len(locked['objects']), 3)
        self.assertEqual(locked['total_compressed_bytes'], 300)
        self.assertTrue(all('sha256' not in o and o['record_count']==2 for o in locked['objects']))
        self.assertEqual(build(docs, 0.0000001, 0.000001, 42), locked)
        with self.assertRaises(ValueError):
            build(docs, 0.0000001, 0.0000002, 42)
        docs['topics']['date']='different-snapshot'
        with self.assertRaises(ValueError):
            build(docs, 0.0000001, 0.000001, 42)
