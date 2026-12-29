"""Weights for the "today's 20" call list. The existing worklist does not use this."""
import os
from dataclasses import dataclass
from datetime import date, datetime
from zoneinfo import ZoneInfo

LOCAL = ZoneInfo("America/New_York")  # Northfork's day, so the year does not end early in UTC.
YEAR_END_WINDOW_DAYS = 30


@dataclass(frozen=True)
class GapWeights:
    """score = risk_score + weight * open gaps.

    Risk scores here run from about 0.5 to 4. A normal gap is worth 1 risk point;
    near year end it is worth 3, so gaps lead but a very high risk still counts.
    """
    normal: float = 1.0
    year_end: float = 3.0
    enabled: bool = True

    @classmethod
    def from_env(cls):
        return cls(normal=float(os.environ.get("GAP_WEIGHT", 1)),
                   year_end=float(os.environ.get("GAP_WEIGHT_YEAR_END", 3)),
                   enabled=os.environ.get("YEAR_END_WEIGHTING", "on").lower() != "off")

    def on(self, day):
        """(weight, days left) for a date. Under 30 days means 29 or fewer."""
        days_left = (date(day.year, 12, 31) - day).days
        near_end = self.enabled and days_left < YEAR_END_WINDOW_DAYS
        return (self.year_end if near_end else self.normal), days_left


def local_day(now: datetime):
    return now.astimezone(LOCAL).date()
