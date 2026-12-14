import contextlib
import io
from pathlib import Path
import tempfile
import unittest
from infra.gke_jobs import main
from infra.source_version import digest, ignored

IMAGE = "us-central1-docker.pkg.dev/p/lake-images/scientific-lake:src-0123456789"


def render(*argv):
    with contextlib.redirect_stdout(io.StringIO()):
        return main(["--image", IMAGE, *argv])


def env_of(manifest):
    container = manifest["spec"]["template"]["spec"]["containers"][0]
    return {e["name"]: e.get("value") for e in container["env"]}, container


class GkeJobTests(unittest.TestCase):
    def test_pipeline_job_reads_manifest_from_minio_and_sizes_executors(self):
        manifest = render("pipeline", "--run-id", "dense_001", "--code-version", "src-0123456789",
                          "--workers", "4", "--cores", "2", "--memory", "4g", "--overhead", "1g",
                          "--request-cores", "1500m")
        env, container = env_of(manifest)
        pod = manifest["spec"]["template"]["spec"]
        self.assertEqual(manifest["metadata"]["name"], "lake-pipeline-dense-001")
        self.assertEqual((pod["serviceAccountName"], pod["nodeSelector"]), ("spark", {"lake-role": "core"}))
        self.assertEqual((env["SPARK_WORKERS"], env["SPARK_EXECUTOR_CORES"], env["SPARK_EXECUTOR_REQUEST_CORES"]),
                         ("4", "2", "1500m"))
        self.assertEqual(env["LAKE_IMAGE"], IMAGE)
        self.assertIn("manifests/dense_001.json", container["args"][0])
        self.assertIn("--compact-target-mb 128", container["args"][0])
        self.assertEqual(container["envFrom"], [{"secretRef": {"name": "lake-credentials"}}])
        self.assertEqual(manifest["spec"]["backoffLimit"], 0)

    def test_benchmark_graph_ingest_and_evidence(self):
        bench = render("benchmark", "--name", "country-smj-w4", "--workers", "4", "--",
                       "--schema", "run_dense_001", "--variant", "smj", "--label", "country_smj_w4")
        env, container = env_of(bench)
        self.assertEqual(container["args"][:3], ["benchmark", "--schema", "run_dense_001"])
        self.assertEqual(env["SPARK_EXECUTOR_CORES"], "1")
        self.assertNotIn("SPARK_EXECUTOR_MEMORY", env)  # benchmarks keep the pilot executor size
        graph = render("graph", "--name", "prod-w4", "--workers", "4", "--driver-memory", "2g", "--",
                       "--schema", "run_dense_001", "--label", "prod")
        self.assertEqual(env_of(graph)[0]["SPARK_DRIVER_MEMORY"], "2g")
        for memory_args in (("--driver-memory", "4g"), ("--extra-conf", "spark.driver.memory=2049m")):
            with self.assertRaisesRegex(ValueError, "at most 2 GiB"):
                render("graph", "--name", "too-large", "--workers", "1", *memory_args)
        tuned = render("benchmark", "--name", "lw0", "--workers", "4", "--extra-conf", "spark.locality.wait=0", "--",
                       "--schema", "run_dense_001", "--label", "lw0")
        self.assertEqual(env_of(tuned)[0]["SPARK_EXTRA_CONF"], "spark.locality.wait=0")
        for bad_conf in ("locality.wait=0", "spark.a=1 2", "spark.hadoop.fs.s3a.secret.key=x"):
            with self.assertRaises(ValueError):
                render("benchmark", "--name", "bad", "--workers", "1", "--extra-conf", bad_conf, "--", "--schema", "run_x")
        from infra.launch import extra_conf
        self.assertEqual(extra_conf("spark.locality.wait=0; spark.shuffle.reduceLocality.enabled=false"),
                         {"spark.locality.wait": "0", "spark.shuffle.reduceLocality.enabled": "false"})
        ingest = render("ingest", "--run-id", "dense_001", "--configmap", "lake-locked-dense")
        volumes = ingest["spec"]["template"]["spec"]["volumes"]
        self.assertEqual(volumes[0]["configMap"]["name"], "lake-locked-dense")
        self.assertIn("manifests/dense_001.json", ingest["spec"]["template"]["spec"]["containers"][0]["args"][0])
        self.assertEqual(render("evidence")["kind"], "Pod")
        for bad in (["pipeline", "--run-id", "Bad", "--code-version", "x", "--workers", "1"],
                    ["benchmark", "--name", "UPPER", "--workers", "1"],
                    ["graph", "--name", "ok", "--workers", "1", "--memory", "lots"],
                    ["benchmark", "--name", "x" * 60, "--workers", "1"],
                    ["pipeline", "--run-id", "a", "--code-version", "x", "--workers", "17"]):
            with self.assertRaises(ValueError):
                render(*bad)


class CodeOverlayTests(unittest.TestCase):
    def test_code_configmap_is_mounted_at_app_and_must_be_current(self):
        from infra.code_configmap import configmap, files
        current = configmap()
        name = current["metadata"]["name"]
        self.assertEqual(name, "lake-code-" + digest("."))
        self.assertIn("pipeline.py", files())
        self.assertIn("infra/gcp-executor.yaml", files())  # pod template read by the driver
        self.assertFalse([f for f in files() if f.startswith(("data/", "results/", ".github/")) or f.endswith(".secret")])
        self.assertIn("README.md", files())  # read by the UTF-8 docs test inside the pod
        manifest = render("--code-configmap", name, "graph", "--name", "g", "--workers", "1", "--", "--schema", "run_x")
        pod = manifest["spec"]["template"]["spec"]
        code = [v for v in pod["volumes"] if v["name"] == "code"][0]["configMap"]
        self.assertEqual(code["name"], name)
        self.assertIn({"key": "analytics--graph.py", "path": "analytics/graph.py"}, code["items"])
        self.assertIn({"name": "code", "mountPath": "/app", "readOnly": True}, pod["containers"][0]["volumeMounts"])
        tests = render("--code-configmap", name, "test", "--name", "suite")
        env, container = env_of(tests)
        self.assertEqual(env["RUN_SPARK_TESTS"], "1")
        self.assertNotIn("envFrom", container)  # the suite needs no credentials
        with self.assertRaises(ValueError):
            render("--code-configmap", "lake-code-src-0000000000", "test", "--name", "stale")


class SourceVersionTests(unittest.TestCase):
    def test_digest_follows_dockerignore_and_line_endings(self):
        rules = ["data", "results", "**/__pycache__", "*.secret", "*.pdf"]
        self.assertTrue(ignored("data/locked.json", rules))
        self.assertTrue(ignored("infra/__pycache__/x.pyc", rules))
        self.assertTrue(ignored("lake.secret", rules))
        self.assertFalse(ignored("infra/launch.py", rules))
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            (root / ".dockerignore").write_text("data\n", encoding="utf-8")
            (root / "a.py").write_bytes(b"x = 1\n")
            (root / "data").mkdir()
            (root / "data" / "big.json").write_text("{}", encoding="utf-8")
            first = digest(root)
            (root / "data" / "big.json").write_text("{\"changed\": 1}", encoding="utf-8")
            self.assertEqual(digest(root), first)  # ignored files do not change the version
            (root / "a.py").write_bytes(b"x = 1\r\n")
            self.assertEqual(digest(root), first)  # CRLF checkout gives the same version
            (root / "a.py").write_bytes(b"x = 2\n")
            self.assertNotEqual(digest(root), first)
            self.assertRegex(first, r"^src-[0-9a-f]{10}$")


if __name__ == "__main__":
    unittest.main()
