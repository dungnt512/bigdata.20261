from pathlib import Path
import unittest
import yaml


class ConfigTests(unittest.TestCase):
    def test_kubernetes_documents_and_rbac_scope(self):
        for path in Path("infra").glob("*.yaml"):
            if path.name.startswith("compose"):
                continue
            for document in yaml.safe_load_all(path.read_text(encoding="utf-8")):
                self.assertIn("apiVersion", document, str(path))
                self.assertIn("kind", document, str(path))
                self.assertEqual(document["metadata"].get("namespace", "lake"), "lake")
                if document["kind"] == "Role":
                    self.assertTrue(all("*" not in rule["resources"] for rule in document["rules"]))

    def test_vietnamese_docs_are_utf8(self):
        for path in (Path("README.md"), *Path("docs").rglob("*.md")):
            text = path.read_text(encoding="utf-8")
            self.assertNotIn("\ufffd", text, str(path))
        self.assertIn("kiểm tra", Path("docs/setup.md").read_text(encoding="utf-8").lower())
