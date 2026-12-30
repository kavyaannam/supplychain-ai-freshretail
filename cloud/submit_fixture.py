"""One-off synthetic job for a personal Databricks Free Edition workspace."""
import argparse
import base64
import csv
import io
from datetime import timedelta
import hashlib
import json
from pathlib import Path
import re


def landing_payload():
    fixture = Path(__file__).resolve().parents[1] / "fixtures" / "demo.csv"
    lines = fixture.read_text(encoding="utf8").splitlines()[1:]
    if len(lines) != 6 or any(not re.fullmatch(r"-?\d+(,-?\d+){10}", line) for line in lines):
        raise ValueError("Expected original demo fixture")
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(["line","raw"])
    writer.writerows(enumerate(lines, start=2))
    return buffer.getvalue().encode()


def submit(host):
    if not re.fullmatch(r"https://[a-zA-Z0-9.-]+\.cloud\.databricks\.com", host):
        raise ValueError("Expected the HTTPS Free Edition workspace origin, without a path.")
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.jobs import NotebookTask, SubmitTask
    from databricks.sdk.service.workspace import ImportFormat, Language
    from databricks.sdk.errors import ResourceAlreadyExists
    from databricks.sdk.service.catalog import VolumeType

    client = WorkspaceClient(host=host, auth_type="external-browser")
    user = client.current_user.me()
    if not user.user_name:
        raise RuntimeError("No workspace identity")
    root = f"/Users/{user.user_name}/SupplyChainAI"
    client.workspace.mkdirs(root)
    client.tables.get("workspace.supplychain_fixture_v1.gold")
    name = "workspace.supplychain_fixture_v1.landing"
    if not any(v.full_name == name for v in client.volumes.list("workspace","supplychain_fixture_v1")):
        client.volumes.create("workspace","supplychain_fixture_v1","landing",VolumeType.MANAGED)
    target = "/Volumes/workspace/supplychain_fixture_v1/landing/demo-v1.csv"
    payload = landing_payload()
    if not any(entry.path == target for entry in client.files.list_directory_contents(target.rsplit("/",1)[0])):
        client.files.upload(target,io.BytesIO(payload),overwrite=False)
    with client.files.download(target).contents as content:
        if content.read() != payload:
            raise ValueError("Landing source differs from the expected fixture")
    print("Verified source in Unity Catalog",flush=True)
    contents = Path(__file__).with_name("free_edition.py").read_bytes()
    path = root + "/synthetic_" + hashlib.sha256(contents).hexdigest()[:12]
    try:
        client.workspace.import_(path, content=base64.b64encode(contents).decode(),
                                 format=ImportFormat.SOURCE, language=Language.PYTHON, overwrite=False)
    except ResourceAlreadyExists:
        from databricks.sdk.service.workspace import ExportFormat
        existing = client.workspace.export(path, format=ExportFormat.SOURCE)
        if base64.b64decode(existing.content).strip() != contents.strip():
            raise RuntimeError("Existing notebook differs. Review it before running.")
    task = SubmitTask(task_key="validate_fixture", notebook_task=NotebookTask(notebook_path=path),
                      timeout_seconds=1200, max_retries=0)
    job = client.jobs.submit(run_name="SupplyChain AI synthetic validation", tasks=[task],
                             timeout_seconds=1300)
    print("Submitted run", job.run_id, flush=True)
    run = job.result(timeout=timedelta(minutes=24))
    response = client.jobs.get_run_output(run.tasks[0].run_id)
    result = json.loads(response.notebook_output.result)
    if result["totals"] != [470,28,442] or result["counts"] != dict(bronze=6,silver=4,quarantine=2,gold=4):
        raise ValueError("Cloud fixture validation failed")
    Path("data").mkdir(exist_ok=True)
    Path("data/databricks_etl.json").write_text(json.dumps(result,indent=2), encoding="utf8")
    print(result)
    return client, root, result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--free-workspace", required=True)
    submit(parser.parse_args().free_workspace.rstrip("/"))
