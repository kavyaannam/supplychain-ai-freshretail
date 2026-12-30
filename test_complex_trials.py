"""Offline checks for the separate, held-out evaluation harness."""
from unittest.mock import Mock

import pytest

from cloud.check_trials import reconcile
from cloud.complex_trials import TRIALS, attempt
from cloud.retail_agent import definition
from cloud.trial_report import display_sql, safe_cell
from genie_contract import CITY, SKU
from genie_service import Blocked


def test_held_out_questions():
    deployed=definition()
    existing=[*deployed["config"]["sample_questions"],
              *deployed["benchmarks"]["questions"],
              *deployed["instructions"]["example_question_sqls"]]
    questions={c.question for _,c in TRIALS}
    assert len(questions)==len(TRIALS)==16
    assert questions.isdisjoint("".join(q["question"]) for q in existing)
    for _,case in TRIALS:
        assert case.source in {CITY,SKU}
        assert case.source in case.sql and ";" not in case.sql
        assert case.sql.startswith(("SELECT ","WITH "))


def test_execution_is_separate_from_correctness():
    _,case=TRIALS[2]
    client=Mock()
    client.sql.return_value=[["32.10"]]
    client.generate.return_value=("unused",case.sql,[["32.1"]])
    assert attempt(client,2)["correct"]
    client.generate.assert_called_once_with(case.question,case,None)
    client.generate.return_value=("unused",case.sql,[["32.1","extra"]])
    row=attempt(client,2)
    assert row["sql_success"] and not row["correct"]
    client.generate.return_value=("unused",case.sql.replace(CITY,SKU),[["32.1"]])
    assert not attempt(client,2)["correct"]
    client.generate.side_effect=Blocked(502,"No SQL")
    failed=attempt(client,2)
    assert not failed["sql_success"] and failed["error"]=="Blocked"


def test_report_requires_reconciliation_and_safe_values():
    assert safe_cell("2024-07-01")=="2024-07-01"
    assert safe_cell("1000.10")=="1,000.10"
    assert safe_cell("<script>test</script>")=="Withheld"
    assert display_sql("SELECT current_user() FROM "+CITY,CITY)=="Withheld"
    assert "&lt;" in display_sql("SELECT 1 FROM "+CITY+" WHERE city_id<3",CITY)
    with pytest.raises(ValueError):
        reconcile(dict(complete=False),[])
    with pytest.raises(ValueError):
        reconcile(dict(complete=True,status=["SUCCESS","1"]),[])


def test_saved_trial_report_is_complete():
    from html import escape
    from pathlib import Path
    report=Path("docs/genie_trials.html").read_text(encoding="utf8")
    assert report.count("data-status=")==len(TRIALS)
    assert report.count("Inspect Genie SQL")==report.count("Inspect reference SQL")==len(TRIALS)
    for title,case in TRIALS:
        assert escape(title) in report and escape(case.question) in report
