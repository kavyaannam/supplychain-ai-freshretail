"""Deploy the Free Edition Lakeflow job. Keep its schedule paused until validation passes."""
import argparse
import base64
import hashlib
import json
from datetime import timedelta
from pathlib import Path
import re

NAME="SupplyChain AI | FreshRetail weekly ETL and quality"
ROOT=Path(__file__).resolve().parent
STATE=ROOT.parent/"data"/"operations_job.json"


def notebook():
    source=(ROOT/"operations.py").read_text(encoding="utf8")
    source=source.replace("# INJECT_RETAIL_SQL",(ROOT/"retail_sql.py").read_text(encoding="utf8"))
    compile(source,"operations","exec")
    return source.encode()


def validate_release(state, version, probe):
    checks=state["checks"]
    baseline=any(c["batch"]==0 and c["status"]=="SUCCESS" and c.get("matched_groups")==1746
                 and c.get("daily_rows")==4850000 and c.get("rejected")==0 for c in checks)
    if not baseline or state["version"]!=version:
        raise ValueError("Require a reconciled baseline and current deployment")
    latest=checks[-1]
    if latest.get("version")!=version or latest["status"]!="NO_CHANGE":
        raise ValueError("Run a no-change check on the deployed version")
    success=next(c for c in reversed(checks) if c["status"]=="SUCCESS")
    if latest["batch"]==success["batch"] and any(
            latest[k]!=success[k] for k in ("daily_rows","observed_hours","spikes","daytime_stockouts","dates")):
        raise ValueError("Reconciliation changed during replay")
    required=("quality","correction","insert","scd","replay","alert_recovery","interruption","digest_guard")
    if (probe.get("host")!=state["host"] or probe.get("version")!=version or
            not all(probe.get(k)=="PASS" for k in required)):
        raise ValueError("Run the isolated revision probe on this workspace and version")


def deploy(host,action):
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service import jobs
    from databricks.sdk.service.workspace import ImportFormat,Language
    if not re.fullmatch(r"https://[a-z0-9-]+\.cloud\.databricks\.com",host):
        raise ValueError("Expected Free Edition origin")
    w=WorkspaceClient(host=host,auth_type="external-browser")
    wh=list(w.warehouses.list())
    if len(wh)!=1 or wh[0].cluster_size!="2X-Small":
        raise RuntimeError("Review workspace and quota")
    w.tables.get("workspace.freshretail_v1.bronze")
    root=f"/Users/{w.current_user.me().user_name}/SupplyChainAI"
    source=notebook()
    version=hashlib.sha256(source).hexdigest()[:12]
    path=f"{root}/Operations_{version}"
    prior=json.loads(STATE.read_text()) if STATE.exists() else None
    if prior and (prior["host"]!=host or w.jobs.get(prior["id"]).settings.name!=NAME):
        raise RuntimeError("Verify deployment target")
    def schedule(active):
        return jobs.CronSchedule(quartz_cron_expression="0 0 8 ? * MON",timezone_id="UTC",
            pause_status=jobs.PauseStatus.UNPAUSED if active else jobs.PauseStatus.PAUSED)
    if action=="deploy":
        if not prior and list(w.jobs.list(name=NAME)):
            raise RuntimeError("Job exists without local state")
        w.workspace.import_(path,content=base64.b64encode(source).decode(),format=ImportFormat.SOURCE,
                            language=Language.PYTHON,overwrite=True)
        task=jobs.Task(task_key="retail_operations",notebook_task=jobs.NotebookTask(notebook_path=path),
                       timeout_seconds=2100,max_retries=0)
        options=dict(name=NAME,tasks=[task],max_concurrent_runs=1,timeout_seconds=2400,
                     schedule=schedule(False),tags={"source":"freshretail","tier":"free"})
        if prior:
            job_id=prior["id"]
            w.jobs.update(job_id,new_settings=jobs.JobSettings(**options))
        else:
            job_id=w.jobs.create(**options).job_id
        history=prior["checks"] if prior else []
        for check in history:
            check.setdefault("version",prior["version"])
        prior=dict(host=host,id=job_id,version=version,checks=history)
        STATE.parent.mkdir(exist_ok=True)
        STATE.write_text(json.dumps(prior,indent=2))
    else:
        if not prior:
            raise RuntimeError("Deploy the job first")
        job_id=prior["id"]
    if action in ("enable","replay","failure-email"):
        tasks=w.jobs.get(job_id).settings.tasks
        if (prior["version"]!=version or len(tasks)!=1 or
                tasks[0].notebook_task.notebook_path!=path):
            raise ValueError("Check deployed notebook version")
    if action=="failure-email":
        owner=w.current_user.me().user_name
        current=w.jobs.get(job_id)
        if current.creator_user_name!=owner or not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+",owner):
            raise ValueError("Check job creator and signed-in email")
        email=jobs.JobEmailNotifications(on_failure=[owner])
        filters=jobs.JobNotificationSettings(no_alert_for_canceled_runs=True,no_alert_for_skipped_runs=True)
        w.jobs.update(job_id,new_settings=jobs.JobSettings(email_notifications=email,notification_settings=filters))
        updated=w.jobs.get(job_id).settings
        if (updated.email_notifications.as_dict()!=email.as_dict() or
                updated.notification_settings!=filters or updated.schedule!=current.settings.schedule):
            raise RuntimeError("Verify failure notification settings and schedule")
        print("Verified owner-only failure email. Canceled and skipped runs suppressed. Schedule unchanged.")
        return
    if action in ("enable","pause"):
        if action=="enable":
            validate_release(prior,version,json.loads(STATE.with_name("revision_probe.json").read_text()))
        w.jobs.update(job_id,new_settings=jobs.JobSettings(schedule=schedule(action=="enable")))
        print(w.jobs.get(job_id).settings.schedule)
        return
    if action=="inspect":
        for r in w.jobs.list_runs(job_id=job_id,limit=5,expand_tasks=True):
            print(r.run_id,r.state.state_message[:500])
        return
    wait=w.jobs.run_now(job_id=job_id)
    print("Job",job_id,"run",wait.run_id,flush=True)
    try:
        run=wait.result(timeout=timedelta(minutes=42))
    except Exception:
        run=w.jobs.get_run(wait.run_id)
        for t in run.tasks:
            print(t.state.state_message[:400])
            out=w.jobs.get_run_output(t.run_id)
            print((out.error or "")[:800])
        raise
    output=w.jobs.get_run_output(run.tasks[0].run_id)
    result=json.loads(output.notebook_output.result)
    print(result,flush=True)
    prior["checks"].append(dict(run=wait.run_id,version=version,**result))
    STATE.write_text(json.dumps(prior,indent=2))


if __name__=="__main__":
    cli=argparse.ArgumentParser()
    cli.add_argument("action",choices=["deploy","replay","enable","pause","inspect","failure-email"])
    cli.add_argument("--free-workspace",required=True)
    args=cli.parse_args()
    deploy(args.free_workspace.rstrip("/"),args.action)
