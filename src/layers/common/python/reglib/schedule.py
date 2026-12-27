"""Timetable helpers.

A section timetable is a list of meetings, for example::

    [{"day": "MON", "start": "09:00", "end": "11:50"}]
"""

DAYS = {"MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"}


def _minutes(hhmm):
    hours, minutes = hhmm.split(":")
    return int(hours) * 60 + int(minutes)


def meetings_overlap(a, b):
    """Two meetings overlap when they are on the same day and their time
    ranges intersect. Back-to-back meetings (one ends 11:50, next starts
    11:50) are NOT a conflict."""
    if a["day"] != b["day"]:
        return False
    return _minutes(a["start"]) < _minutes(b["end"]) and _minutes(b["start"]) < _minutes(a["end"])


def schedules_conflict(schedule_a, schedule_b):
    for meeting_a in schedule_a or []:
        for meeting_b in schedule_b or []:
            if meetings_overlap(meeting_a, meeting_b):
                return True
    return False


def describe(schedule):
    return ", ".join(f"{m['day']} {m['start']}-{m['end']}" for m in schedule or [])
