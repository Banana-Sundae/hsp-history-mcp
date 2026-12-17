"""HSP History: an MCP server for past GB train punctuality.

Asks National Rail's Historical Service Performance (HSP) API only when a question needs it,
and keeps every answer in SQLite so the same run is never downloaded twice.

HSP has two calls: serviceMetrics (which trains ran between two stations, with their run IDs)
and serviceDetails (one run's booked and actual times). It refuses overlapping calls when busy,
so this server makes one call at a time. Long requests carry on in the background: a tool
returns what it has after WAIT_SECONDS, and asking again picks up the rest from the cache.
"""

import asyncio
import calendar
import collections
import json
import logging
import os
import re
import secrets
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

import uvicorn
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from starlette.responses import PlainTextResponse
from starlette.routing import Route

log = logging.getLogger("hsp")
DATA = Path(os.environ.get("DATA_DIR", Path(__file__).resolve().parent))
API_KEY = os.environ.get("HSP_API_KEY", "").strip()
BASE_URL = (
    os.environ.get("HSP_BASE_URL", "").strip()
    or "https://api1.raildata.org.uk/1010-historical-service-performance-_hsp_1_1"
).rstrip("/")
PORT = int(os.environ.get("PORT") or 8765)
DAILY_LIMIT = int(os.environ.get("HSP_DAILY_LIMIT") or 1500)
WAIT_SECONDS = float(os.environ.get("WAIT_SECONDS") or 40)
PAUSE = float(os.environ.get("HSP_PAUSE") or 0.3)
BACKOFF = float(os.environ.get("HSP_BACKOFF") or 2)
HISTORY_DAYS = 365  # HSP is meant to hold about a year...
FIRST_DAY = date(2026, 6, 1)  # ...but records before June 2026 were deleted on 10 December 2026
SETTLE_DAYS = 3  # answers about days this recent may still change...
RECENT_TTL = 12 * 3600  # ...so they are asked for again after 12 hours
LONDON = ZoneInfo("Europe/London")
DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
BANDS = ["on_time", "1_to_5_late", "6_to_10_late", "11_to_14_late", "15_plus_late"]
Days = Literal["weekdays", "saturday", "sunday", "all"]


class HspError(Exception):
    """Stops a whole request: the message is shown to the user."""


class RunError(HspError):
    """One answer was bad; other runs can still be tried."""


def today() -> date:
    return datetime.now(LONDON).date()


def oldest_day() -> date:
    """The earliest day worth asking HSP about."""
    return max(today() - timedelta(HISTORY_DAYS), FIRST_DAY)


# ---------------------------------------------------------------- cache

class Store:
    def __init__(self, path: Path):
        self.lock = threading.RLock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        with self.lock, self.db:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS lists(
                  route TEXT, d_from TEXT, d_to TEXT, services TEXT, fetched REAL,
                  PRIMARY KEY(route, d_from, d_to));
                CREATE TABLE IF NOT EXISTS runs(rid TEXT PRIMARY KEY, body TEXT, fetched REAL);
                CREATE TABLE IF NOT EXISTS calls(day TEXT PRIMARY KEY, n INTEGER);
            """)

    def all(self, sql, *args):
        with self.lock:
            return self.db.execute(sql, args).fetchall()

    def run(self, sql, *args):
        with self.lock, self.db:
            self.db.execute(sql, args)

    @staticmethod
    def fresh(last_day: date, fetched: float, empty: bool) -> bool:
        """Settled answers are kept for good. Recent or empty ones expire after 12 hours."""
        settled = datetime.fromtimestamp(fetched, LONDON).date() >= last_day + timedelta(SETTLE_DAYS)
        return (settled and not empty) or time.time() - fetched < RECENT_TTL

    def lists(self, route: str, start: date, end: date):
        """(services, days covered) from cached lists that touch start..end."""
        services, covered = [], set()
        for a, b, body, fetched in self.all(
            "SELECT d_from, d_to, services, fetched FROM lists WHERE route=? AND d_to>=? AND d_from<=?",
            route, start.isoformat(), end.isoformat(),
        ):
            first, last, found = date.fromisoformat(a), date.fromisoformat(b), json.loads(body)
            if self.fresh(last, fetched, not found):
                services += found
                covered.update(first + timedelta(n) for n in range((last - first).days + 1))
        return services, covered

    def get_run(self, rid: str):
        row = self.all("SELECT body, fetched FROM runs WHERE rid=?", rid)
        if not row:
            return None
        body = json.loads(row[0][0])
        end = body["stops"][-1] if body["stops"] else None
        # A finished run never changes. One with no ending recorded yet is asked for again for a while.
        done = end and (end["ata"] or end["reason"])
        return body if done or self.fresh(rid_date(rid), row[0][1], False) else None

    def calls_today(self) -> int:
        row = self.all("SELECT n FROM calls WHERE day=?", today().isoformat())
        return row[0][0] if row else 0


def rid_date(rid: str) -> date:
    return datetime.strptime(rid[:8], "%Y%m%d").date()


# ---------------------------------------------------------------- HSP API

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):  # never carry the API key to another address
        return None


class Hsp:
    def __init__(self, store: Store):
        self.store = store
        self.slot = threading.Lock()  # one call at a time, for every request
        self.opener = urllib.request.build_opener(NoRedirect)

    def post(self, path: str, body: dict, timeout: float) -> dict:
        if not API_KEY:
            raise HspError("HSP_API_KEY is not set yet. Add it to the container's settings in Unraid.")
        request = urllib.request.Request(
            f"{BASE_URL}/{path}", json.dumps(body).encode(), method="POST",
            headers={"x-apikey": API_KEY, "Content-Type": "application/json",
                     "Accept": "application/json", "User-Agent": "hsp-history-mcp/1.0"},
        )
        why = ""
        for attempt in range(5):
            if attempt:
                time.sleep(min(BACKOFF * 2 ** (attempt - 1), 30))
            with self.slot:
                if self.store.calls_today() >= DAILY_LIMIT:
                    raise HspError(f"Today's own limit of {DAILY_LIMIT} HSP calls is used up. "
                                   "Saved results still work; the rest can be fetched tomorrow.")
                self.store.run("INSERT INTO calls VALUES(?,1) ON CONFLICT(day) DO UPDATE SET n=n+1",
                               today().isoformat())
                try:
                    with self.opener.open(request, timeout=timeout) as response:
                        answer = json.loads(response.read())
                    time.sleep(PAUSE)
                    return answer
                except urllib.error.HTTPError as error:
                    error.close()
                    if error.code in (401, 403):
                        raise HspError(f"HSP refused the API key (HTTP {error.code}). Check that the "
                                       "subscription is approved and the key is the HSP product's own.") from None
                    if error.code not in (429, 500, 502, 503, 504):
                        raise RunError(f"HSP rejected the request (HTTP {error.code}).") from None
                    why = f"HTTP {error.code}"
                except ValueError:
                    raise RunError("HSP's answer was not readable.") from None
                except OSError as error:  # timeouts and connection failures
                    why = type(error).__name__
            log.info("HSP %s: %s, attempt %d", path, why, attempt + 1)
        raise HspError(f"HSP did not answer after 5 tries ({why}). Results so far are saved; try again later.")

    def fetch_list(self, route: str, start: date, end: date) -> None:
        frm, to, t_from, t_to, day_type = route.split("|")
        answer = self.post("serviceMetrics", {
            "from_loc": frm, "to_loc": to, "from_time": t_from, "to_time": t_to,
            "from_date": start.isoformat(), "to_date": end.isoformat(), "days": day_type,
        }, timeout=180)
        if not isinstance(answer, dict) or not isinstance(answer.get("Services"), list):
            raise HspError("HSP's train list was not in the expected format.")
        services = []
        for item in answer["Services"]:
            a = item.get("serviceAttributesMetrics") or {}
            rids = [r for r in a.get("rids") or [] if re.fullmatch(r"\d{8}\w+", str(r))]
            if minutes(a.get("gbtt_ptd")) is not None and rids:
                services.append({"dep": a["gbtt_ptd"], "arr": a.get("gbtt_pta") or "",
                                 "origin": a.get("origin_location") or "",
                                 "dest": a.get("destination_location") or "",
                                 "toc": a.get("toc_code") or "", "rids": rids})
        self.store.run("INSERT OR REPLACE INTO lists VALUES(?,?,?,?,?)", route, start.isoformat(),
                       end.isoformat(), json.dumps(services), time.time())

    def fetch_run(self, rid: str) -> dict:
        answer = self.post("serviceDetails", {"rid": rid}, timeout=60)
        details = answer.get("serviceAttributesDetails") if isinstance(answer, dict) else None
        if not isinstance(details, dict) or not isinstance(details.get("locations"), list):
            raise RunError("HSP's train details were not in the expected format.")
        body = {"rid": rid, "date": details.get("date_of_service") or rid_date(rid).isoformat(),
                "toc": details.get("toc_code") or "",
                "stops": [{"crs": s.get("location") or "", "pta": s.get("gbtt_pta") or "",
                           "ptd": s.get("gbtt_ptd") or "", "ata": s.get("actual_ta") or "",
                           "atd": s.get("actual_td") or "", "reason": str(s.get("late_canc_reason") or "")}
                          for s in details["locations"]]}
        self.store.run("INSERT OR REPLACE INTO runs VALUES(?,?,?)", rid, json.dumps(body), time.time())
        return body


# ---------------------------------------------------------------- working out what happened

def minutes(hhmm) -> int | None:
    text = str(hhmm or "").replace(":", "")
    if not re.fullmatch(r"([01]\d|2[0-3])[0-5]\d", text):
        return None
    return int(text[:2]) * 60 + int(text[2:])


def clock(hhmm: str) -> str | None:
    return f"{hhmm[:2]}:{hhmm[2:]}" if minutes(hhmm) is not None else None


def late(booked: str, actual: str) -> int | None:
    """Minutes late (negative is early), allowing for midnight."""
    b, a = minutes(booked), minutes(actual)
    return None if b is None or a is None else (a - b + 720) % 1440 - 720


def judge(run: dict, frm: str, to: str) -> dict | None:
    """One run seen as a trip from `frm` to `to`. None if it was not booked to make that trip."""
    stops = run["stops"]
    i = next((n for n, s in enumerate(stops) if s["crs"] == frm and s["ptd"]), None)
    j = None if i is None else next(
        (n for n in range(i + 1, len(stops)) if stops[n]["crs"] == to and stops[n]["pta"]), None)
    if j is None:
        return None
    a, b = stops[i], stops[j]
    trip = {"date": run["date"], "rid": run["rid"], "operator": run["toc"],
            "booked_departure": clock(a["ptd"]), "actual_departure": clock(a["atd"]),
            "booked_arrival": clock(b["pta"]), "actual_arrival": clock(b["ata"]),
            "departure_late": late(a["ptd"], a["atd"]), "arrival_late": late(b["pta"], b["ata"]),
            "reason_code": b["reason"] or a["reason"] or None}
    if trip["arrival_late"] is not None:
        trip["status"] = "ran"
    elif b["reason"] and not stops[j - 1]["atd"]:
        # Never left the stop before, and HSP gives a reason: cancelled, wholly or part way.
        trip["status"] = "cut_short" if a["atd"] else "cancelled"
    else:
        trip["status"] = "no_record"  # could be a gap in the data, so never counted as a cancellation
    return trip


def band(mins: int) -> str:
    return BANDS[0 if mins <= 0 else 1 if mins <= 5 else 2 if mins <= 10 else 3 if mins < 15 else 4]


def pct(part: int, whole: int) -> float | None:
    return round(100 * part / whole, 1) if whole else None


def group(trips: list[dict], over: int) -> dict:
    delays = [t["arrival_late"] for t in trips if t["status"] == "ran"]
    n_late = sum(d > over for d in delays)
    return {"arrived": len(delays), "late": n_late, "late_percent": pct(n_late, len(delays)),
            "average_minutes_late": round(sum(max(d, 0) for d in delays) / len(delays), 1) if delays else None,
            "cancelled_or_cut_short": sum(t["status"] in ("cancelled", "cut_short") for t in trips)}


def summarise(trips: list[dict], over: int) -> dict:
    delays = sorted(t["arrival_late"] for t in trips if t["status"] == "ran")
    counts = collections.Counter(map(band, delays))
    status = collections.Counter(t["status"] for t in trips)
    by_day, by_month = collections.defaultdict(list), collections.defaultdict(list)
    for t in trips:
        by_day[date.fromisoformat(t["date"]).weekday()].append(t)
        by_month[t["date"][:7]].append(t)
    return {
        "trips_found": len(trips), "arrived": len(delays),
        "cancelled": status["cancelled"], "cut_short_before_destination": status["cut_short"],
        "no_record": status["no_record"],
        "arrival_bands": {b: {"trips": counts[b], "percent": pct(counts[b], len(delays))} for b in BANDS},
        f"more_than_{over}_min_late": group(trips, over),
        "median_minutes_late": delays[len(delays) // 2] if delays else None,
        "worst_minutes_late": delays[-1] if delays else None,
        "by_weekday": {DAY_NAMES[d]: group(by_day[d], over) for d in sorted(by_day)},
        "by_month": {m: group(by_month[m], over) for m in sorted(by_month)},
        "trips_by_minutes_late": {str(k): v for k, v in sorted(collections.Counter(delays).items())},
        "booked_times_seen": dict(collections.Counter(
            f"{t['booked_departure']}-{t['booked_arrival']}" for t in trips)),
    }


# ---------------------------------------------------------------- requests that may outlast a tool call

def crs(code: str) -> str:
    code = code.strip().upper()
    if not re.fullmatch(r"[A-Z]{3}", code):
        raise ToolError(f"'{code}' is not a three-letter station code such as NBY or PAD.")
    return code


def need_time(text: str) -> int:
    value = minutes(text.strip())
    if value is None:
        raise ToolError(f"'{text}' is not a 24-hour time such as 08:19.")
    return value


def day_types(days: str) -> list[str]:
    return {"weekdays": ["WEEKDAY"], "saturday": ["SATURDAY"], "sunday": ["SUNDAY"],
            "all": ["WEEKDAY", "SATURDAY", "SUNDAY"]}[days]


def day_type(d: date) -> str:
    return {5: "SATURDAY", 6: "SUNDAY"}.get(d.weekday(), "WEEKDAY")


def period(start: str | None, end: str | None, default_days: int) -> tuple[date, date, list[str]]:
    notes, yesterday = [], today() - timedelta(1)
    try:
        last = date.fromisoformat(end) if end else yesterday
        first = date.fromisoformat(start) if start else min(last, yesterday) - timedelta(default_days - 1)
    except ValueError:
        raise ToolError("Dates must be written YYYY-MM-DD.") from None
    if last > yesterday:
        last = yesterday
        notes.append("Ends yesterday: HSP is for completed days, so use a live source for today.")
    if first > last:
        raise ToolError("The start date must be before the end date, and in the past.")
    if first < oldest_day():
        notes.append(f"HSP has nothing before {oldest_day()}. Older days appear only if already saved here.")
    return first, last, notes


def months(first: date, last: date):
    """Whole months touching first..last, newest first."""
    d = last.replace(day=1)
    while d >= first.replace(day=1):
        yield d, d.replace(day=calendar.monthrange(d.year, d.month)[1])
        d = (d - timedelta(1)).replace(day=1)


class Search:
    """Trains between two stations in a daily time window, over a period."""

    def __init__(self, frm, to, t_from: int, t_to: int, first: date, last: date, days: str):
        # Windows snap to quarter hours and lists cover whole months, so questions share answers.
        lo, hi = t_from // 15 * 15, min(-(-t_to // 15) * 15, 1439)
        self.first, self.last, self.types = first, last, day_types(days)
        self.routes = {t: f"{frm}|{to}|{lo // 60:02}{lo % 60:02}|{hi // 60:02}{hi % 60:02}|{t}"
                       for t in self.types}

    def missing(self):
        oldest, newest = oldest_day(), today() - timedelta(1)
        for start, end in months(self.first, self.last):
            a, b = max(start, oldest), min(end, newest)
            if a > b:
                continue
            want = [a + timedelta(n) for n in range((b - a).days + 1)]
            for kind, route in self.routes.items():
                covered = store.lists(route, a, b)[1]
                if any(d not in covered and day_type(d) == kind and self.first <= d <= self.last for d in want):
                    yield route, a, b

    def trains(self):
        """{date: {rid: service}} from the cache."""
        found = collections.defaultdict(dict)
        for kind, route in self.routes.items():
            for service in store.lists(route, self.first, self.last)[0]:
                for rid in service["rids"]:
                    d = rid_date(rid)
                    if self.first <= d <= self.last and day_type(d) == kind:
                        found[d][rid] = service
        return found


class Job(threading.Thread):
    """Fills the cache for a search: first the monthly lists, then the runs `pick` chooses."""

    running: dict[str, "Job"] = {}
    guard = threading.Lock()

    def __init__(self, key, search, pick):
        super().__init__(daemon=True)
        self.key, self.search, self.pick = key, search, pick
        self.error, self.failed, self.stage = None, 0, "finding trains"

    @classmethod
    def begin(cls, key, search, pick) -> "Job":
        with cls.guard:
            job = cls.running.get(key)
            if not job:
                job = cls.running[key] = cls(key, search, pick)
                job.start()
            return job

    def run(self):
        try:
            for route, a, b in list(self.search.missing()):
                hsp.fetch_list(route, a, b)
            self.stage = "fetching journeys"
            for rid in self.pick(self.search):
                if store.get_run(rid) is None:
                    try:
                        hsp.fetch_run(rid)
                    except RunError as error:
                        self.failed += 1
                        log.warning("run %s: %s", rid, error)
                        if self.failed >= 5:
                            raise HspError(f"Several journeys could not be read. {error}") from None
        except HspError as error:
            self.error = str(error)
        except Exception:
            log.exception("request failed")
            self.error = "Something went wrong in the server; its log has the details."
        finally:
            with self.guard:
                self.running.pop(self.key, None)


async def wait(job: Job) -> bool:
    """True once the job is over, False if it is still going after WAIT_SECONDS."""
    stop = time.monotonic() + WAIT_SECONDS
    while job.is_alive() and time.monotonic() < stop:
        await asyncio.sleep(0.2)
    return not job.is_alive()


def progress(job: Job, finished: bool, **counts) -> dict:
    state = {"complete": finished and not job.error and not job.failed, **counts}
    if not finished:
        state["stage"] = job.stage
        state["note"] = ("Still fetching in the background. These figures are partial: call again with the "
                         "same arguments in a minute for the rest. Nothing is fetched twice.")
    if job.error:
        state["error"] = job.error
    if job.failed:
        state["journeys_that_could_not_be_read"] = job.failed
    return state


# ---------------------------------------------------------------- tools

mcp = MCPServer("HSP History", instructions=(
    "Past punctuality of GB passenger trains, from 1 June 2026 and up to a year back, from National Rail's Historical "
    "Service Performance data. Completed days only: use a live rail source for today. Station codes are "
    "three-letter CRS codes. Answers are cached. A first long request can take several minutes, so when "
    "progress.complete is false, say the figures are partial and call again with the same arguments. "
    "Lateness is whole minutes at the destination against the public timetable. 'no_record' means HSP has "
    "no times and no reason, so it is a data gap, not a cancellation."))


@mcp.tool()
async def train_history(from_station: str, to_station: str, departure_time: str,
                        start_date: str | None = None, end_date: str | None = None,
                        days: Days = "weekdays", late_over_minutes: int = 2,
                        time_flex_minutes: int = 10, include_trips: bool = False) -> dict:
    """How punctual one regular train has been, e.g. the 08:19 from NBY to PAD.

    Returns arrivals by lateness band, the share more than late_over_minutes late, and the same by
    weekday and by month. Each day it follows the train booked closest to departure_time, within
    time_flex_minutes, because booked times move when timetables change (see booked_times_seen).

    departure_time: booked public departure from from_station, HH:MM.
    start_date, end_date: YYYY-MM-DD. Default: the last 90 days up to yesterday. Data starts on 2026-06-01.
    include_trips: also list every trip, newest first. trips_by_minutes_late is enough for custom bands.
    """
    frm, to, target = crs(from_station), crs(to_station), need_time(departure_time)
    flex = max(0, min(time_flex_minutes, 60))
    over = max(0, late_over_minutes)
    first, last, notes = period(start_date, end_date, 90)
    search = Search(frm, to, max(target - flex, 0), min(target + flex, 1439), first, last, days)

    def closest(found: Search) -> dict[str, date]:
        chosen = {}
        for d, trains in sorted(found.trains().items(), reverse=True):
            gaps = {rid: abs(minutes(s["dep"]) - target) for rid, s in trains.items()}
            best = min(gaps.values())
            if best <= flex:
                chosen.update({rid: d for rid, gap in gaps.items() if gap == best})
        return chosen

    job = Job.begin(f"history|{frm}|{to}|{target}|{flex}|{first}|{last}|{days}", search, closest)
    finished = await wait(job)
    chosen, trips, read = closest(search), {}, 0
    for rid, d in chosen.items():
        run = store.get_run(rid)
        read += run is not None
        trip = judge(run, frm, to) if run else None
        # Two entries for one day's train (a replanned copy): keep the one that ran.
        if trip and (d not in trips or (trip["status"] == "ran" and trips[d]["status"] != "ran")):
            trips[d] = trip
    result = {"train": f"{departure_time} {frm} to {to}", "from_date": first.isoformat(),
              "to_date": last.isoformat(), "days": days,
              "progress": progress(job, finished, journeys_found=len(chosen), journeys_read=read),
              "notes": notes, **summarise(list(trips.values()), over)}
    if trips:
        result["first_trip_date"], result["last_trip_date"] = min(trips).isoformat(), max(trips).isoformat()
    if include_trips:
        result["trips"] = [trips[d] for d in sorted(trips, reverse=True)]
    return result


@mcp.tool()
async def list_trains(from_station: str, to_station: str, time_from: str, time_to: str,
                      start_date: str | None = None, end_date: str | None = None,
                      days: Days = "weekdays") -> dict:
    """Which direct trains ran between two stations in a time window, and on how many days.

    Cheap: one HSP call per month and day type. Use it to find a train's booked time before
    train_history. Default period: the last 28 days. The window can be up to 4 hours.
    """
    frm, to, lo, hi = crs(from_station), crs(to_station), need_time(time_from), need_time(time_to)
    if not 0 <= hi - lo <= 240:
        raise ToolError("time_to must be after time_from, by 4 hours at most.")
    first, last, notes = period(start_date, end_date, 28)
    search = Search(frm, to, lo, hi, first, last, days)
    job = Job.begin(f"list|{frm}|{to}|{lo}|{hi}|{first}|{last}|{days}", search, lambda _: [])
    finished = await wait(job)
    rows = collections.defaultdict(list)
    for d, trains in search.trains().items():
        for rid, s in trains.items():
            if lo <= minutes(s["dep"]) <= hi:
                rows[s["dep"], s["arr"], s["origin"], s["dest"], s["toc"]].append((d, rid))
    return {"from_date": first.isoformat(), "to_date": last.isoformat(), "days": days,
            "progress": progress(job, finished), "notes": notes,
            "trains": [{"departs": clock(k[0]), "arrives": clock(k[1]), "train_starts_at": k[2],
                        "train_ends_at": k[3], "operator": k[4], "days_in_timetable": len({d for d, _ in runs}),
                        "last_date": max(runs)[0].isoformat(), "last_rid": max(runs)[1]}
                       for k, runs in sorted(rows.items())]}


@mcp.tool()
async def journey_detail(rid: str) -> dict:
    """Booked and actual times at every stop of one past run. rid comes from train_history
    (include_trips) or list_trains. reason is National Rail's delay or cancellation code."""
    if not re.fullmatch(r"\d{8}\w{1,12}", rid):
        raise ToolError("That is not a valid run ID.")
    try:
        run = store.get_run(rid) or await asyncio.to_thread(hsp.fetch_run, rid)
    except HspError as error:
        return {"error": str(error)}
    return {"rid": rid, "date": run["date"], "operator": run["toc"], "stops": [
        {"station": s["crs"], "booked_arrival": clock(s["pta"]), "actual_arrival": clock(s["ata"]),
         "booked_departure": clock(s["ptd"]), "actual_departure": clock(s["atd"]),
         "minutes_late": late(s["pta"], s["ata"]) if s["ata"] else late(s["ptd"], s["atd"]),
         "reason": s["reason"] or None} for s in run["stops"]]}


@mcp.tool()
async def server_status() -> dict:
    """Whether the HSP key is set, how much is saved, and how many HSP calls were made today."""
    return {"api_key_set": bool(API_KEY), "journeys_saved": store.all("SELECT count(*) FROM runs")[0][0],
            "train_lists_saved": store.all("SELECT count(*) FROM lists")[0][0],
            "hsp_calls_today": store.calls_today(), "daily_call_limit": DAILY_LIMIT,
            "requests_running": len(Job.running)}


# ---------------------------------------------------------------- start

def connector_token() -> str:
    """The secret part of the address. Made on first start unless MCP_TOKEN sets it."""
    token = os.environ.get("MCP_TOKEN", "").strip()
    path = DATA / "mcp_token.txt"
    if not token and path.exists():
        token = path.read_text().strip()
    if not token:
        token = secrets.token_urlsafe(24)
        path.write_text(token + "\n")
        path.chmod(0o600)
    if not re.fullmatch(r"[A-Za-z0-9_-]{16,}", token):
        raise SystemExit("MCP_TOKEN must be at least 16 letters, digits, - or _.")
    return token


store = Store(DATA / "hsp_cache.sqlite")
hsp = Hsp(store)


def build_app(token: str):
    # The secret path is the lock on the door, so the reverse proxy may use any host name.
    app = mcp.streamable_http_app(
        streamable_http_path=f"/{token}/mcp", json_response=True, stateless_http=True,
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))

    async def health(_):
        return PlainTextResponse("ok")

    app.router.routes.append(Route("/health", health))
    return app


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    TOKEN = connector_token()
    log.info("HSP key: %s", "set" if API_KEY else "NOT SET (add HSP_API_KEY when it arrives)")
    log.info("Connector address: https://YOUR-DOMAIN/%s/mcp", TOKEN)
    uvicorn.run(build_app(TOKEN), host="0.0.0.0", port=PORT, access_log=False, log_level="warning")
