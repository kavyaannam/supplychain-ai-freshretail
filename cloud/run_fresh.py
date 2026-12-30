"""Land verified FreshRetailNet-50K splits, then submit one serverless notebook."""
import argparse
import base64
from datetime import timedelta
import hashlib
import json
from pathlib import Path
import re

HASHES={"train":"6706832db892bbae4969c19d87e07975d2543d2ba7d7d4756360654785de5a3d",
        "eval":"1b118840664280c6b88bffc84c80ee1f54c05d911e354b7599e5da10995e960e"}

def digest(stream):
    return hashlib.file_digest(stream, "sha256").hexdigest()

def run(host):
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.catalog import VolumeType
    from databricks.sdk.service.jobs import NotebookTask, SubmitTask
    from databricks.sdk.service.workspace import ImportFormat, Language
    if not re.fullmatch(r"https://[a-z0-9-]+\.cloud\.databricks\.com", host):
        raise ValueError("Free Edition origin required")
    client=WorkspaceClient(host=host,auth_type="external-browser")
    root=f"/Users/{client.current_user.me().user_name}/SupplyChainAI"
    client.workspace.mkdirs(root)
    if not any(s.name=="freshretail_v1" for s in client.schemas.list("workspace")):
        client.schemas.create("freshretail_v1","workspace",comment="FreshRetailNet-50K, Dingdong-Inc, CC BY 4.0. Derived ETL tables.")
    if not any(v.name=="landing" for v in client.volumes.list("workspace","freshretail_v1")):
        client.volumes.create("workspace","freshretail_v1","landing",VolumeType.MANAGED)
    directory="/Volumes/workspace/freshretail_v1/landing"
    existing={entry.path for entry in client.files.list_directory_contents(directory)}
    for split,expected in HASHES.items():
        local=Path("data/candidates")/(split+".parquet")
        remote=directory+"/"+local.name
        with local.open("rb") as f:
            if digest(f)!=expected:
                raise ValueError("Source checksum mismatch")
            f.seek(0)
            if remote not in existing:
                client.files.upload(remote,f,overwrite=False)
        with client.files.download(remote).contents as stream:
            check=hashlib.sha256()
            for chunk in iter(lambda:stream.read(1024*1024),b""):
                check.update(chunk)
            if check.hexdigest()!=expected:
                raise ValueError("Volume checksum mismatch")
        print("Verified",split,flush=True)
    source=Path(__file__).with_name("fresh_etl.py").read_bytes()
    path=root+"/FreshRetail_"+hashlib.sha256(source).hexdigest()[:12]
    client.workspace.import_(path,content=base64.b64encode(source).decode(),format=ImportFormat.SOURCE,
                             language=Language.PYTHON,overwrite=True)
    task=SubmitTask(task_key="fresh_etl",notebook_task=NotebookTask(notebook_path=path),
                    timeout_seconds=2400,max_retries=0)
    job=client.jobs.submit(run_name="FreshRetailNet · full hourly Delta ETL",tasks=[task],timeout_seconds=2500)
    print("Submitted",job.run_id,flush=True)
    result=job.result(timeout=timedelta(minutes=45))
    output=client.jobs.get_run_output(result.tasks[0].run_id)
    data=json.loads(output.notebook_output.result)
    Path("data/fresh_etl.json").write_text(json.dumps(data),encoding="utf8")
    print({k:v for k,v in data.items() if k!="rows"})

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--free-workspace",required=True)
    run(p.parse_args().free_workspace.rstrip("/"))
