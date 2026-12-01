import tempfile
import json
from pathlib import Path
import unittest
from experiments.event_metrics import extract
from experiments.compare import compare
from experiments.fault import choose_executor
from unittest.mock import patch, MagicMock


class ExperimentTests(unittest.TestCase):
    def test_fault_client_driver_needs_no_application_label(self):
        from experiments.fault import main
        driver = {'metadata':{'name':'job-driver-1','uid':'driver-uid'},'status':{'phase':'Running'}}
        pods = {'items':[{'metadata':{'name':name,'labels':{'spark-role':'executor','spark-app-selector':'ours'},
                         'ownerReferences':[{'uid':uid}]},'status':{'phase':'Running'}}
                         for name,uid in [('e1','driver-uid'),('e2','driver-uid'),('foreign','other-uid')]]}
        source = MagicMock()
        source.__enter__.return_value.read.return_value = json.dumps([
            {'stageId':7,'numActiveTasks':1,'numCompletedTasks':2,'numTasks':4}]).encode()
        with tempfile.TemporaryDirectory() as root:
            output = str(Path(root)/'fault.json')
            argv = ['fault','--ui','http://not-accessed','--app-id','app','--driver-pod','job-driver-1',
                    '--namespace','lake','--context','test','--stage','7','--output',output]
            with patch('sys.argv',argv), patch('urllib.request.urlopen',return_value=source), \
                 patch('subprocess.check_output',side_effect=[json.dumps(driver),json.dumps(pods)]) as command, \
                 patch('builtins.print'):
                main()
            record = json.loads(Path(output).read_text())
            self.assertEqual(record['executor'],'e1')
            self.assertEqual(record['driver_uid'],'driver-uid')
            self.assertFalse(record['executed'])
            self.assertEqual(command.call_count,2)
            self.assertEqual(command.call_args_list[0].args[0][-5:],['get','pod','job-driver-1','-o','json'])

    def test_metrics_retry_and_peak_memory(self):
        events = [{"Event": "SparkListenerJobStart", "Stage IDs": [1],
                   "Properties": {"spark.jobGroup.id": "run_0"}}]
        for duration, peak in ((10, 100), (30, 200)):
            events.append({"Event": "SparkListenerTaskEnd", "Stage ID": 1,
                "Task Info": {"Launch Time": 100, "Finish Time": 100+duration},
                "Task Metrics": {"Peak Execution Memory": peak,
                                 "Shuffle Read Metrics": {"Remote Bytes Read": 50}}})
        result = extract(events)[0]
        self.assertEqual(result["shuffle_read_bytes"], 100)
        self.assertEqual(result["peak_task_execution_memory"], 200)
        self.assertEqual(result["task_max_median"], 1.5)
        self.assertIsNone(result["disk_spill"])

    def test_compare_refuses_wrong_result(self):
        with tempfile.TemporaryDirectory() as root:
            p = Path(root) / "runs.jsonl"
            row = dict(label="a", digest="abc", input_rows=10, percent=100, seconds=2)
            p.write_text(json.dumps(row)+"\n"+json.dumps({**row, "seconds": 4}))
            self.assertEqual(compare([p])["a"]["median_seconds"], 3)
            p.write_text(p.read_text()+"\n"+json.dumps({**row, "digest": "wrong"}))
            with self.assertRaises(ValueError):
                compare([p])

    def test_fault_selects_only_correct_executors(self):
        def pod(name, role, app):
            return {"metadata": {"name": name, "labels": {"spark-role": role, "spark-app-selector": app}},
                    "status": {"phase": "Running"}}
        pods = {"items": [pod("driver", "driver", "ours"), pod("e1", "executor", "ours"),
                          pod("e2", "executor", "ours"), pod("foreign", "executor", "other")]}
        self.assertEqual(choose_executor(pods, "ours"), "e1")
        with self.assertRaises(ValueError):
            choose_executor(pods, "other")
