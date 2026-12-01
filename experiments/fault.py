"""Observe an explicitly selected active join stage, delete exactly one executor.

Run against a test application only. Dry-run is default; --execute performs deletion.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import time
import urllib.request


def choose_executor(pods, selector, driver_uid=None):
    candidates = [p for p in pods["items"] if p.get("metadata", {}).get("labels", {}).get("spark-role") == "executor"
                  and p["metadata"]["labels"].get("spark-app-selector") == selector
                  and p.get("status", {}).get("phase") == "Running"
                  and not p["metadata"].get("deletionTimestamp")
                  and (driver_uid is None or any(o.get("uid") == driver_uid for o in p["metadata"].get("ownerReferences", [])))]
    if len(candidates) < 2:
        raise ValueError("Require at least two running executors from this application")
    return sorted(p["metadata"]["name"] for p in candidates)[0]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--ui", required=True, help="Port-forwarded Spark UI, e.g. http://127.0.0.1:4040")
    parser.add_argument("--app-id", required=True)
    parser.add_argument("--selector", help="Optional extra executor spark-app-selector check")
    parser.add_argument("--driver-pod", required=True, help="Client driver Job pod name; no driver label needed")
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--context", required=True)
    parser.add_argument("--stage", required=True, type=int, help="Active expensive join/shuffle stage inspected in UI")
    parser.add_argument("--output", required=True)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    if not all(re.fullmatch(r"[a-zA-Z0-9_.:-]+", x) for x in (args.app_id, args.driver_pod, args.namespace, args.selector or "unused")):
        raise ValueError("Invalid identifier")
    command = ["kubectl", "--context", args.context, "-n", args.namespace]
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        with urllib.request.urlopen(f"{args.ui.rstrip('/')}/api/v1/applications/{args.app_id}/stages?status=active", timeout=10) as source:
            stages = json.load(source)
        matches = [s for s in stages if s["stageId"] == args.stage and s.get("numActiveTasks", 0) > 0
                   and s.get("numCompletedTasks", 0) >= 0.25 * s["numTasks"]]
        if matches:
            driver = json.loads(subprocess.check_output(command + ["get", "pod", args.driver_pod, "-o", "json"], text=True))
            if driver["metadata"]["name"] != args.driver_pod or driver.get("status", {}).get("phase") != "Running":
                raise ValueError("Selected driver is not running")
            pods = json.loads(subprocess.check_output(command + ["get", "pods", "-l", "spark-role=executor", "-o", "json"], text=True))
            owned = [p for p in pods["items"] if any(o.get("uid") == driver["metadata"]["uid"] for o in p["metadata"].get("ownerReferences", []))]
            selectors = {p["metadata"]["labels"].get("spark-app-selector") for p in owned}
            if len(selectors) != 1 or None in selectors or (args.selector and args.selector not in selectors):
                raise ValueError("Cannot bind executor application to selected driver owner UID")
            selector = next(iter(selectors))
            pod = choose_executor({"items": owned}, selector, driver["metadata"]["uid"])
            evidence = {"at_utc": datetime.now(timezone.utc).isoformat(), "app_id": args.app_id,
                        "namespace": args.namespace, "context": args.context, "selector": selector,
                        "driver_pod": args.driver_pod, "driver_uid": driver["metadata"]["uid"],
                        "executor": pod, "stage": matches[0], "executed": args.execute}
            # Persist intent before deletion, then actual response.
            path = Path(args.output)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
            if args.execute:
                evidence["kubectl_result"] = subprocess.check_output(command + ["delete", "pod", pod, "--grace-period=0", "--force", "--wait=false"], text=True)
                path.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
            print(json.dumps(evidence, indent=2))
            return
        time.sleep(2)
    raise TimeoutError("Selected join stage did not reach the injection point; nothing deleted")


if __name__ == "__main__":
    main()
