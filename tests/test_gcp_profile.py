import copy
from pathlib import Path
import unittest
import yaml
from infra.gcp_profile import transform


class GcpProfileTests(unittest.TestCase):
    def test_low_cost_placement_and_actual_worker_isolation(self):
        # Use the real renderer output shape, without contacting any cloud API.
        docs = list(yaml.safe_load_all(Path("infra/stack.yaml").read_text()))
        result = list(transform(copy.deepcopy(docs), 100))
        volumes = [d for d in result if d["kind"] == "PersistentVolumeClaim"]
        self.assertTrue(all(d["spec"]["storageClassName"] == "lake-standard" for d in volumes))
        minio = next(d for d in volumes if d["metadata"]["name"] == "minio-data")
        self.assertEqual(minio["spec"]["resources"]["requests"]["storage"], "100Gi")
        job = yaml.safe_load(Path("infra/pipeline-job.yaml").read_text())
        command = job["spec"]["template"]["spec"]["containers"][0]["args"][0]
        job["spec"]["template"]["spec"]["containers"][0]["args"][0] = command.replace("REPLACE_COMMIT", "abc123")
        transformed = list(transform([job]))[0]
        pod = transformed["spec"]["template"]["spec"]
        self.assertEqual(pod["nodeSelector"], {"lake-role": "core"})
        container = pod["containers"][0]
        self.assertEqual(container["command"], ["python", "-m", "infra.launch"])
        env = {e["name"]: e.get("value") for e in container["env"]}
        self.assertEqual(env["SPARK_EXECUTOR_NODE_ROLE"], "worker")
        self.assertIn("demo_001", container["args"])
        template = yaml.safe_load(Path("infra/gcp-executor.yaml").read_text())
        required = template["spec"]["affinity"]["podAntiAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]
        self.assertEqual(required[0]["topologyKey"], "kubernetes.io/hostname")
