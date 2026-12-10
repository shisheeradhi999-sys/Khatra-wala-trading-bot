import json
import sqlite3
from datetime import UTC, datetime

from haise_hunter.abstention_review import review


def test_blinded_collection_and_one_terminal_review(tmp_path):
    reports = tmp_path / "research_reports"
    reports.mkdir()
    lab = tmp_path / "ml_lab"
    lab.mkdir()
    start = datetime(2026, 1, 1, tzinfo=UTC)
    (reports / "forward_abstention_v1.protocol.json").write_text(
        json.dumps({"registered_at": start.isoformat(), "run": "r"})
    )
    with sqlite3.connect(lab / "forward.sqlite3") as db:
        db.execute(
            "create table prediction(mint,decision,chosen,scores,result,pnl,outcome_version,run,k)"
        )
        db.executemany(
            "insert into prediction values(?,?,?,?,?,?,?,?,?)",
            [
                (
                    str(i),
                    start.timestamp() + s,
                    1,
                    '{"mean":0.05}',
                    "mark_based_exit",
                    0.002,
                    "curve_marks_v2",
                    "r",
                    4,
                )
                for i, s in enumerate((-100, 1, 86402))
            ],
        )
    interim = review(lab, start.timestamp() + 3600)
    assert interim["forecasts"] == 1 and "outcomes" not in interim
    end = start.timestamp() + 30 * 86400 + 420
    result = review(lab, end)
    assert result["outcomes"]["positive_mean_filter"]["marked"] == 2
    assert result["state"] == "reviewed_withheld"
    assert review(lab, end + 1) == result
