import asyncio
import os
import sys
import tempfile
from datetime import date, timedelta
from pathlib import Path

os.environ["DATA_DIR"] = tempfile.mkdtemp()
os.environ["HSP_API_KEY"] = "test"
sys.path.insert(0, str(Path(__file__).parents[1]))
import server  # noqa: E402

DAY = server.today() - timedelta(10)
while DAY.weekday() > 4:
    DAY -= timedelta(1)
RID = DAY.strftime("%Y%m%d") + "7600001"


def stop(crs, pta="", ptd="", ata="", atd="", reason=""):
    return {"location": crs, "gbtt_pta": pta, "gbtt_ptd": ptd, "actual_ta": ata, "actual_td": atd,
            "late_canc_reason": reason}


def judged(*stops):
    keys = {"location": "crs", "gbtt_pta": "pta", "gbtt_ptd": "ptd", "actual_ta": "ata", "actual_td": "atd",
            "late_canc_reason": "reason"}
    run = {"rid": RID, "date": DAY.isoformat(), "toc": "GW",
           "stops": [{keys[k]: v for k, v in s.items()} for s in stops]}
    return server.judge(run, "NBY", "PAD")


def test_midnight_and_early():
    assert server.late("2358", "0003") == 5
    assert server.late("0002", "2359") == -3


def test_status():
    assert judged(stop("NBY", "", "0819", "", "0820"), stop("PAD", "0859", "", "0901"))["arrival_late"] == 2
    assert judged(stop("NBY", "", "0819"), stop("PAD", "0859", reason="1"))["status"] == "cancelled"
    assert judged(stop("NBY", "", "0819"), stop("PAD", "0859"))["status"] == "no_record"
    assert judged(stop("NBY", "", "0819", "", "0820"), stop("RDG", "0834", "0835", "0836", "", "1"),
                  stop("PAD", "0859", reason="1"))["status"] == "cut_short"


def test_bands():
    assert [server.band(m) for m in (-1, 0, 1, 5, 6, 10, 11, 14, 15)] == [
        server.BANDS[i] for i in (0, 0, 1, 1, 2, 2, 3, 3, 4)]


def test_history_is_cached(monkeypatch):
    calls = []

    def post(path, body, timeout):
        calls.append(path)
        if path == "serviceDetails":
            return {"serviceAttributesDetails": {"date_of_service": DAY.isoformat(), "toc_code": "GW", "rid": RID,
                    "locations": [stop("NBY", "", "0819", "", "0820"), stop("PAD", "0859", "", "0902")]}}
        found = [] if not body["from_date"] <= DAY.isoformat() <= body["to_date"] else [
            {"serviceAttributesMetrics": {"origin_location": "PLY", "destination_location": "PAD",
             "gbtt_ptd": "0819", "gbtt_pta": "0859", "toc_code": "GW", "rids": [RID]}}]
        return {"Services": found}

    monkeypatch.setattr(server.hsp, "post", post)

    def ask():
        return asyncio.run(server.train_history("nby", "PAD", "08:19", DAY.isoformat(), DAY.isoformat()))

    first = ask()
    assert first["progress"]["complete"] and first["arrival_bands"]["1_to_5_late"]["trips"] == 1
    assert len(calls) == 2
    assert ask() == first and len(calls) == 2


def test_months():
    assert len(list(server.months(date(2025, 12, 16), date(2026, 12, 15)))) == 13


def test_never_asks_before_the_first_day(monkeypatch):
    monkeypatch.setattr(server, "today", lambda: date(2026, 12, 17))
    search = server.Search("NBY", "PAD", 499, 499, date(2025, 12, 17), date(2026, 12, 16), "weekdays")
    asked = [a for _, a, _ in search.missing()]
    assert min(asked) == date(2026, 6, 1) and len(asked) == 7
    monkeypatch.setattr(server, "today", lambda: date(2028, 1, 1))
    assert server.oldest_day() == date(2027, 1, 1)
