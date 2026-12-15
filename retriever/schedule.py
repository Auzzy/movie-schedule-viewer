import calendar
import re
from datetime import date, datetime, timedelta

from retriever.utils import offset_timezone
from tzlocal import get_localzone_name

# Handles anything from "2hr 41min" to "2 hrs 41 mins" and "41 min"
RUNTIME_RE = re.compile(r"(?:(?P<hr>\d) ?hrs?)? ?(?:(?P<min>\d\d?\d?) ?mins?)?")
LANGUAGE_RE = re.compile("([a-z]+) spoken with ([a-z]+) subtitles")

WEEKDAYS = [day.lower() for day in calendar.day_name]
WEEKDAY_ABBRS = [abbr.lower() for abbr in calendar.day_abbr]
MONTHS = [day.lower() for day in calendar.month_name]
MONTH_ABBRS = [abbr.lower() for abbr in calendar.month_abbr]
PIVOT_DAY = WEEKDAYS.index("thursday")

SYSTEM_TZNAME = get_localzone_name()


class ParseError(ValueError):
    pass


def time_str_parser(value, *, tzname=None):
    tz = offset_timezone(tzname or SYSTEM_TZNAME)
    if value[-1] in ("p", "a"):
        value = value.replace('p', 'pm').replace('a', 'am')
    time_fmt = "%I:%M%p" if value[-2:] in ("pm", "am") else "%H:%M"
    try:
        return datetime.strptime(value, time_fmt).replace(tzinfo=tz).timetz()
    except ValueError:
        raise ParseError("Expected time in HH:MM format, optionally with am/pm.")

def date_str_parser(value, *, tzname=None):
    tz = offset_timezone(tzname or SYSTEM_TZNAME)
    value = value.lower()
    today = datetime.now(tz).date()
    if value == "today":
        return today
    elif value == "tomorrow":
        return today + timedelta(days=1)
    elif value in WEEKDAYS or value in WEEKDAY_ABBRS:
        weekdayno = WEEKDAYS.index(value) if value in WEEKDAYS else WEEKDAY_ABBRS.index(value)
        return today + timedelta(days=(weekdayno - today.weekday()) % 7)
    else:
        try:
            showdate = datetime.fromisoformat(value).astimezone(tz).date()
        except ValueError:
            raise ParseError("Expected date in ISO format (YYYY-MM-DD).")

        if showdate < today:
            raise ParseError(f"Cannot choose a date in the past: {showdate.isoformat()} < {today.isoformat()}")

        return showdate

def date_range_str_parser(value, *, tzname=None):
    tz = offset_timezone(tzname or SYSTEM_TZNAME)
    today = datetime.now(tz).date()
    if value in MONTHS or value in MONTH_ABBRS:
        monthno = MONTHS.index(value) if value in MONTHS else MONTH_ABBRS.index(value)
        year = today.year + (0 if today.month <= monthno else 1)
        start_day = today.day if today.month == monthno else 1
        start = date(year=year, month=monthno, day=start_day)
        end_day = calendar.monthrange(year, monthno)[1]
        end = date(year=year, month=monthno, day=end_day)
    elif value.lower() == "movie week":
        start = today
        days_left = 6 if start.weekday() == PIVOT_DAY else ((PIVOT_DAY - start.weekday() - 1) % 7)
        end = start + timedelta(days=days_left)
    elif value.lower() == "next movie week":
        days_to_pivot = 7 if today.weekday() == PIVOT_DAY else ((PIVOT_DAY - today.weekday()) % 7)
        start = today + timedelta(days=days_to_pivot)
        end = start + timedelta(days=6)
    else:
        try:
            start = date_str_parser(value)
        except ParseError:
            try:
                start = date_str_parser(value[:10])
            except ParseError:
                start_str, end_str = value.split("-", 1)
                start = date_str_parser(start_str.strip())
                end = date_str_parser(end_str.strip())
            else:
                end = date_str_parser(value[10:].split('-', 1)[1].strip())
        else:
            end = start

    if start > end:
        raise ParseError(f"The end date cannot come before the start date: {end.isoformat()} - {start.isoformat()}")

    return (start, end)

class Filter:
    @staticmethod
    def empty():
        return Filter(None, None, None, None, None, None)

    def __init__(self, earliest_start, latest_start, movies, exclude_movies, fmts, exclude_fmts):
        self.earliest_start = earliest_start
        self.latest_start = latest_start
        self.movies = [m.lower() for m in (movies or [])]
        self.exclude_movies = [m.lower() for m in (exclude_movies or [])]
        self.fmts = fmts
        self.exclude_fmts = exclude_fmts

    def apply_movie_filter(self, name):
        if self.movies:
            return name.lower() in self.movies
        elif self.exclude_movies:
            return name.lower() not in self.exclude_movies
        return True

    def apply_start_filter(self, start):
        if self.earliest_start and start < self.earliest_start:
            return False
        if self.latest_start and start > self.latest_start:
            return False
        return True


class Showing:
    @staticmethod
    def _parse_showtime(raw_showtime, day, tzname):
        tz = offset_timezone(tzname)
        if isinstance(raw_showtime, datetime):
            showtime = raw_showtime
        else:
            try:
                showtime = datetime.fromisoformat(raw_showtime)
            except Exception:
                raw_showtime = raw_showtime.replace('p', 'pm').replace('a', 'am').replace('mm', 'm').replace(" ", "")
                try:
                    parsed_showtime = datetime.strptime(raw_showtime, "%I:%M%p")
                except Exception:
                    parsed_showtime = datetime.strptime(raw_showtime, "%I%p")
                showtime = datetime.combine(day, parsed_showtime.timetz())
        return showtime.replace(tzinfo=tz)

    @staticmethod
    def create(id_, raw_start_time, runtime_min, day, tzname, fmt, screen, language=None, programs=set(), **extra_properties):
        start = Showing._parse_showtime(raw_start_time, day, tzname)
        end = start + timedelta(minutes=runtime_min)
        lang = language or "UNKNOWN"
        return Showing(id_, fmt, lang, programs, start, end, screen, **extra_properties)

    def __init__(self, id_, fmt, language, programs, start, end, screen=None, **extra_properties):
        self.id = str(id_) if id_ else None
        self.fmt = fmt
        self.language = language
        self.programs = set(programs)
        self.start = start
        self.end = end
        self.screen = str(screen) if screen else None
        self.extra_properties = extra_properties

    def filter(self, filter_params):
        return filter_params.apply_start_filter(self.start.timetz())

    def output(self, show_date):
        date_str = f"{self.start.strftime('%a %B %d')} " if show_date else ""
        time_fmt = "%H:%M"
        dur_str = f"{self.start.strftime(time_fmt)}"
        if self.start != self.end:
            dur_str += f" - {self.end.strftime(time_fmt)}"

        lang_str = f" ({self.language})" if self.language not in ("UNKNOWN", "English") else ""
        programs_str = f" ({', '.join(sorted(self.programs))})" if self.programs else ""
        screen_str = f" ({self.screen})" if self.screen else ""

        return f"{date_str}{dur_str} ({self.fmt}){lang_str}{programs_str}{screen_str}"


class Movie:
    @staticmethod
    def _parse_runtime(runtime_str):
        re_match = RUNTIME_RE.match(runtime_str)
        hr = re_match.group("hr") or 0
        min = re_match.group("min") or 0
        return int(hr) * 60 + int(min or 0)

    @staticmethod
    def create(name, runtime):
        runtime_min = Movie._parse_runtime(runtime) if "hr" in runtime or "min" in runtime else int(runtime)
        return Movie(name, runtime_min)

    def __init__(self, name, runtime_min):
        self.name = name
        self.runtime_min = runtime_min
        self.showings = []

    def add_raw_showing(self, id_, raw_time, day, tzname, fmt, screen=None, language=None, programs=set(), **extra_properties):
        self.showings.append(Showing.create(id_, raw_time, self.runtime_min, day, tzname, fmt, screen, language, programs, **extra_properties))

    @property
    def first(self):
        return min(self.showings, key=lambda s: s.start).start

    @property
    def last(self):
        return max(self.showings, key=lambda s: s.start).start

    def __bool__(self):
        return bool(self.showings)

    def filter(self, filter_params):
        new_movie = Movie(self.name, self.runtime_min)

        if not filter_params.apply_movie_filter(self.name):
            return new_movie

        for showing in self.showings:
            if showing.filter(filter_params):
                new_movie.showings.append(showing)
        return new_movie

    def output(self, name_only, date_only, schedule_start, schedule_end):
        multi_day = schedule_start != schedule_end

        output = self.name
        if not name_only:
            if date_only:
                first, last = min(self.showings, key=lambda s: s.start), max(self.showings, key=lambda s: s.start)
                if multi_day and (first.start.date() != schedule_start or last.start.date() != schedule_end):
                    first_date_str = first.start.strftime('%a, %B %d')
                    last_date_str = last.start.strftime('%a, %B %d')
                    output += f" ({first_date_str}" + (")" if first_date_str == last_date_str else f" to {last_date_str})")
            else:
                output += '\n' + '\n'.join(showing.output(multi_day) for showing in sorted(self.showings, key=lambda s: s.start))
        return output

    def __len__(self):
        return len(self.showings)


class DaySchedule:
    def __init__(self, theater, day):
        self.theater = theater
        self.day = day
        self.movies = []

    def add_raw_movie(self, name, runtime):
        new_movie = Movie.create(name, str(runtime))
        self.movies.append(new_movie)
        return new_movie

    def filter(self, filter_params):
        new_schedule = DaySchedule(self.theater, self.day)
        for movie in self.movies:
            filtered_movie = movie.filter(filter_params)
            if filtered_movie:
                new_schedule.movies.append(filtered_movie)
        return new_schedule

    def output(self, name_only, date_only):
        date_str = self.day.strftime('%a, %B %d, %Y')
        seplen = len(date_str) + 2
        output = f"""{'-' * seplen}
 {date_str}
{'-' * seplen}
"""
        output += '\n'.join(movie.output(name_only, False, self.day, self.day) for movie in sorted(self.movies, key=lambda m: m.name))
        return output

    def __len__(self):
        return sum(len(m) for m in self.movies)


class FullSchedule:
    @staticmethod
    def create(schedules):
        theaters = {schedule.theater for schedule in schedules}
        if len(theaters) > 1:
            raise ValueError(f"A schedule must cover a single theater. Found {len(theaters)}: {', '.join(sorted(list(theaters)))}")

        theater = list(theaters)[0]

        movies = {movie.name: movie for movie in schedules[0].movies}
        days = [schedules[0].day]
        for schedule in schedules[1:]:
            days.append(schedule.day)
            for movie in schedule.movies:
                if movie.name in movies:
                    movies[movie.name].showings.extend(movie.showings)
                else:
                    movies[movie.name] = movie

        days = sorted(days)
        return FullSchedule(theater, days[0], days[-1], movies.values())

    def __init__(self, theater, start, end, movies):
        self.theater = theater
        self.start = start
        self.end = end
        self.movies = movies

    def output(self, name_only, date_only):
        single_day = self.start != self.end

        start_date_str = self.start.strftime('%a, %B %d, %Y')
        end_date_str = self.end.strftime('%a, %B %d, %Y')
        date_str = start_date_str + (f" - {end_date_str}" if single_day else "")
        seplen = len(date_str) + 2
        output = f"""{'-' * seplen}
 {date_str}
{'-' * seplen}
"""
        # output += '\n'.join(movie.output(name_only, show_date=show_date) for movie in sorted(self.movies, key=lambda m: m.name))
        movie_lines = []
        for movie in sorted(self.movies, key=lambda m: m.name):
            movie_date_only = date_only and (self.start != movie.first.date() or self.end != movie.last.date())
            movie_lines.append(movie.output(name_only, date_only, self.start, self.end))
        output += '\n'.join(movie_lines)
        return output

    def __len__(self):
        return sum(len(m) for m in self.movies)
