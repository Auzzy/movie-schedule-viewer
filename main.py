import itertools
import os
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Annotated, Any
from zoneinfo import ZoneInfo

from fastapi import Body, Cookie, FastAPI, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from ical.calendar import Calendar
from ical.calendar_stream import IcsCalendarStream
from ical.event import Event
from pydantic import BaseModel

from retriever import orm
from retriever.movie_times_lib import collect_schedule, \
        gather_fandango_screens_by_theater, gather_fandango_screens_new_showtimes, \
        send_error_email, send_deletion_report, send_multi_error_email, send_watchlist_notification
from retriever.schedule import Filter, FullSchedule
from retriever.utils import get_days_to_scan, offset_timezone


app = FastAPI()

app.mount("/static", StaticFiles(directory="static"), name="static")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost",
        "http://localhost:8080",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Type"]
)

templates = Jinja2Templates(directory=".", trim_blocks=True, lstrip_blocks=True)


def _check_write_permission(client_id):
    if not client_id:
        raise ValueError("No client ID included in request. Please request one and add it to your browser's local storage.")

    clients = os.environ.get("MOVIE_VIEWER_CLIENTS", "").split(',')
    if client_id not in clients:
        raise RuntimeError("Unauthorized client.")


def _showtimes_to_ics(showtimes):
    calendar = Calendar()
    for showtime in showtimes:
        description = showtime["format"]
        if showtime["programs"]:
            description += ", ".join(sorted(showtime["programs"]))
        calendar.events.append(
            Event(
                summary=showtime["title"],
                description=description,
                location=showtime["theater"],
                start=showtime["start_time"],
                end=showtime["end_time"]
            )
        )

    return IcsCalendarStream.calendar_to_ics(calendar)


def _load_visibility(theater, first_time, last_time, *, client_id):
    showtimes = _load_theater_showtimes(theater, first_time, last_time)
    visibility = orm.load_visibility(client_id=client_id) if client_id else {}

    titles = {s["title"] for s in showtimes}
    return {title: visibility.get(title, True) for title in titles}


def _load_theater_showtimes(theater, first_time, last_time, title=None):
    last_time = last_time or first_time
    return orm.load_showtimes(first_time, last_time, theater, title)


@app.get("/", response_class=HTMLResponse)
def read_root(request: Request, client_id: Annotated[str | None, Cookie()] = None):
    if client_id is None:
        allow_editing = None
    else:
        try:
            _check_write_permission(client_id)
            allow_editing = True
        except (ValueError, RuntimeError):
            allow_editing = False

    context = {"allow_editing": allow_editing}
    return templates.TemplateResponse(request=request, name="index.html", context=context)


@app.get("/showtimes/{theater}/{first_time}/{last_time}")
def request_showtimes(theater: str, first_time: datetime, last_time: datetime):
    showtimes = _load_theater_showtimes(theater, first_time, last_time)
    return {"showtimes": showtimes}

@app.get("/showtimes/{theater}/{first_time}/{last_time}/visibility")
def request_visibility(theater: str, first_time: datetime, last_time: datetime, client_id: Annotated[str | None, Cookie()] = None):
    visibility = _load_visibility(theater, first_time, last_time, client_id=client_id)
    return {"visibility": visibility}

@app.put("/movies/{title:path}/hide")
def request_hide_movie(title, client_id: Annotated[str | None, Cookie()] = None):
    _check_write_permission(client_id)

    orm.hide_movie(title, client_id=client_id)
    return {}

@app.put("/movies/{title:path}/show")
def request_show_movie(title, client_id: Annotated[str | None, Cookie()] = None):
    _check_write_permission(client_id)

    orm.show_movie(title, client_id=client_id)
    return {}

@app.post("/export-ics")
def request_export_ics(payload: dict[str, Any], client_id: Annotated[str | None, Cookie()] = None):
    _check_write_permission(client_id)

    ics_stream = _showtimes_to_ics(payload["showtimes"])
    return Response(content=ics_stream, media_type="text/calendar")

@app.get("/schedule/{first_time}/{last_time}")
def load_schedule(first_time: datetime, last_time: datetime, client_id: Annotated[str | None, Cookie()] = None):
    _check_write_permission(client_id)

    schedule = orm.load_schedule(first_time, last_time, client_id=client_id)
    return {
        "schedule": schedule
    }

@app.post("/schedule/{first_time}/{last_time}/clear")
def clear_schedule(first_time: datetime, last_time: datetime, client_id: Annotated[str | None, Cookie()] = None):
    _check_write_permission(client_id)

    schedule = orm.clear_schedule(first_time, last_time, client_id=client_id)
    return {}

@app.post("/schedule/new-showtime")
def add_showtime_to_schedule(showtime: dict[str, Any], client_id: Annotated[str | None, Cookie()] = None):
    _check_write_permission(client_id)

    orm.add_to_schedule(showtime, client_id=client_id)
    return {}

@app.post("/schedule/remove-showtime")
def remove_showtime_from_schedule(showtime: dict[str, Any], client_id: Annotated[str | None, Cookie()] = None):
    _check_write_permission(client_id)

    orm.remove_from_schedule(showtime, client_id=client_id)
    return {}

@app.post("/schedule/sync/{theater}/{showtime_id}")
def sync_showtime_to_schedule(theater: str, showtime_id: str, client_id: Annotated[str | None, Cookie()] = None):
    _check_write_permission(client_id)

    return {
        "showtime": orm.sync_showtime_to_schedule(showtime_id, theater, client_id=client_id)
    }

@app.get("/theaters")
def request_theaters(isopen: bool | None = None):
    theaters = orm.get_theaters(is_open=isopen)
    return {"names": [info["name"] for info in theaters]}

@app.get("/theaters/last-updated")
def request_theaters_last_updated():
    theaters_last_update = orm.theaters_last_update()
    updates_in_local_tz = {}
    for theater, last_update_utc_str in theaters_last_update.items():
        last_update_utc = datetime.fromisoformat(last_update_utc_str)
        theater_info = orm.get_theater(theater)
        if not theater_info:
            print(f"[ERROR] There should not be showtimes in the DB for theaters that are not also in the DB.")
            continue

        last_update_tz = last_update_utc.astimezone(offset_timezone(theater_info["tzname"]))
        updates_in_local_tz[theater] = last_update_tz.isoformat()

    return {"updates": updates_in_local_tz}

@app.get("/watchlist")
def request_watchlist(client_id: Annotated[str | None, Cookie()] = None):
    _check_write_permission(client_id)

    return {
        "watchlist": [entry["title"] for entry in orm.load_watchlist(client_id)]
    }

@app.post("/watchlist/add")
def add_to_watchlist(title: Annotated[str, Body(embed=True)], client_id: Annotated[str | None, Cookie()] = None):
    _check_write_permission(client_id)

    orm.add_to_watchlist(title, client_id=client_id)
    return {}

@app.post("/watchlist/remove")
def remove_from_watchlist(title: Annotated[str, Body(embed=True)], client_id: Annotated[str | None, Cookie()] = None):
    _check_write_permission(client_id)

    orm.remove_from_watchlist(title, client_id=client_id)
    return {}

@app.get("/update-showtimes")
def scan():
    start_time = datetime.now(timezone.utc)
    try:
        print(f"Showtime scan starting at {datetime.now(timezone.utc)} UTC")

        error_by_theater = {}

        days_to_scan = get_days_to_scan()
        theaters_to_scan = os.environ.get("MOVIE_VIEWER_THEATERS", "").split(",")
        for theater_name in theaters_to_scan:
            try:
                theater = orm.get_theater(theater_name, is_open=True)
                if not theater:
                    print(f"Tried to scan closed theater: {theater_name}")
                    continue

                tz = offset_timezone(theater["tzname"])
                today = datetime.now(tz).date()
                date_range = (today, today + timedelta(days=days_to_scan))

                print(f"Updating the showtimes for {theater_name} between {date_range[0].isoformat()} and {date_range[1].isoformat()}...")
                schedule = collect_schedule(theater_name, None, date_range, Filter.empty(), True)
                if schedule:
                    orm.store_showtimes(schedule)
            except Exception as exc:
                error_by_theater[theater_name] = exc

        gather_fandango_screens_new_showtimes(start_time)

        print(f"Showtime scan completed at {datetime.now(timezone.utc)} UTC with {len(error_by_theater)} error(s)")
        success = not bool(error_by_theater)

        if error_by_theater:
            send_multi_error_email(error_by_theater.values())
    except Exception as exc:
        send_error_email(exc)
        success = False
    finally:
        end_time = datetime.now(timezone.utc)
        orm.log_task(orm.Task.UPDATE_SHOWTIMES, start_time, end_time, success)

@app.get("/send-deletion-report")
def scan_deletions():
    start_time = datetime.now(timezone.utc)

    success = send_deletion_report()

    end_time = datetime.now(timezone.utc)
    orm.log_task(orm.Task.DELETION_REPORT, start_time, end_time, success)

@app.get("/send-watchlist-notifications")
def send_watchlist_notifications():
    start_time = datetime.now(timezone.utc)

    success = send_watchlist_notification()

    end_time = datetime.now(timezone.utc)
    orm.log_task(orm.Task.WATCHLIST_NOTIFICATIONS, start_time, end_time, success)

@app.get("/gather-fandango-auditoriums/{theater}")
def run_gather_fandango_screens(theater: str):
    start_time = datetime.now(timezone.utc)

    print(f"Gather {theater} auditoriums starting at {start_time} UTC")

    success = gather_fandango_screens_by_theater(theater)

    end_time = datetime.now(timezone.utc)
    orm.log_task(orm.Task.GATHER_FANDANGO_SCREENS, start_time, end_time, success)

    print(f"Completed gather {theater} auditoriums at {end_time} UTC")


@app.get("/schedule/rss/")
@app.get("/schedule/rss/{path_client_id}/")
def schedule_rss(client_id: Annotated[str | None, Cookie()] = None, path_client_id: str | None = None):
    client_id = path_client_id or client_id

    schedule = orm.load_whole_schedule(client_id=client_id)
    ics_stream = _showtimes_to_ics(schedule)
    return Response(content=ics_stream, media_type="text/calendar")

















############# START FOR NEW PAGE - SPLIT LATER ############################
@app.get("/movie-finder", response_class=HTMLResponse)
def movie_finder(request: Request):
    return templates.TemplateResponse(request=request, name="moviefinder.html", context={})


@app.get("/movie-finder/titles")
def load_titles():
    return {
        "titles": orm.load_titles()
    }

@app.get("/movie-finder/{title}/showtimes")
def title_showtimes(title: str):
    return {
        "showtimes": orm.title_showtimes(title)
    }
