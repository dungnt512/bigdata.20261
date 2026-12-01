import unittest
from unittest.mock import Mock
from botocore.exceptions import ClientError
from ingest.run import upload, retry, validate_inventory
import tempfile
from pathlib import Path


class IngestionTests(unittest.TestCase):
    def test_retry_transient_only(self):
        operation = Mock(side_effect=[TimeoutError(), "ok"])
        self.assertEqual(retry(operation, sleep=lambda _: None), "ok")
        self.assertEqual(operation.call_count, 2)
        with self.assertRaises(ValueError):
            retry(Mock(side_effect=ValueError("integrity failure")), sleep=lambda _: None)

    def test_upload_conditional_and_immutable_collision(self):
        obj = {"key": "works/part.gz", "size": 3, "sha256": "a"*64}
        client = Mock()
        head = {"ContentLength": 3, "Metadata": {"sha256": "a"*64}}
        client.head_object.side_effect = [ClientError({"Error": {"Code": "404"}}, "HeadObject"), head]
        with tempfile.TemporaryDirectory() as root:
            local = Path(root)/"part.gz"
            local.write_bytes(b"abc")
            self.assertEqual(upload(client, "raw", obj, local), "uploaded")
            self.assertEqual(client.put_object.call_args.kwargs["IfNoneMatch"], "*")
            client.head_object.side_effect = None
            client.head_object.return_value = head
            self.assertEqual(upload(client, "raw", obj, local), "skipped")
            client.head_object.return_value = {**head, "ContentLength": 4}
            with self.assertRaises(ValueError):
                upload(client, "raw", obj, local)

    def test_manifest_rejects_traversal_and_duplicate(self):
        obj = {"key": "works/part.gz", "entity": "works", "size": 1, "sha256": "a"*64}
        validate_inventory({"snapshot": "test", "objects": [obj]})
        for rows in ([obj, obj], [{**obj, "key": "../part.gz"}], [{**obj, "sha256": "bad"}]):
            with self.assertRaises(ValueError):
                validate_inventory({"snapshot": "test", "objects": rows})
