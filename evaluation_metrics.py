"""Streaming count metrics with calendar-month and meteorological-season reports."""

from dataclasses import dataclass, fields

import numpy as np


def season_for_month(year, month):
    """Return the season's year and name; December belongs to next year's winter."""
    if not 1 <= month <= 12:
        raise ValueError("Month must be between 1 and 12.")
    if month in (12, 1, 2):
        return year + (month == 12), "winter"
    if month <= 5:
        return year, "spring"
    if month <= 8:
        return year, "summer"
    return year, "autumn"


@dataclass
class _Totals:
    rows: int = 0
    positive_rows: int = 0
    absolute: float = 0.0
    squared: float = 0.0
    positive_absolute: float = 0.0
    target_sum: float = 0.0
    target_squared: float = 0.0

    @classmethod
    def from_arrays(cls, actual, prediction):
        actual = np.asarray(actual, dtype=np.float64)
        prediction = np.asarray(prediction, dtype=np.float64)
        if actual.ndim != 1 or actual.shape != prediction.shape:
            raise ValueError("Actual counts and predictions must be matching 1D arrays.")
        if not np.isfinite(actual).all() or not np.isfinite(prediction).all():
            raise ValueError("Evaluation counts and predictions must be finite.")
        if (actual < 0).any():
            raise ValueError("Actual counts must be nonnegative.")
        error = prediction - actual
        absolute = np.abs(error)
        positive = actual > 0
        return cls(
            rows=int(actual.size),
            positive_rows=int(positive.sum()),
            absolute=float(absolute.sum()),
            squared=float(np.square(error).sum()),
            positive_absolute=float(absolute[positive].sum()),
            target_sum=float(actual.sum()),
            target_squared=float(np.square(actual).sum()),
        )

    def add(self, other):
        for field in fields(self):
            setattr(self, field.name, getattr(self, field.name) + getattr(other, field.name))

    def metrics(self):
        if not self.rows:
            raise ValueError("Cannot summarize an empty evaluation set.")
        return {
            "rows": self.rows,
            "positive_rows": self.positive_rows,
            "mae": self.absolute / self.rows,
            "rmse": float(np.sqrt(self.squared / self.rows)),
            "positive_mae": (
                self.positive_absolute / self.positive_rows if self.positive_rows else float("nan")
            ),
            "zero_baseline_mae": self.target_sum / self.rows,
            "zero_baseline_rmse": float(np.sqrt(self.target_squared / self.rows)),
        }


class CountMetricReport:
    """Pool error sums across batches, rather than averaging batch/month metrics."""

    def __init__(self, target, split):
        self.target = target
        self.split = split
        self.overall = _Totals()
        self.monthly = {}
        self.seasonal = {}

    def update(self, year, month, actual, prediction):
        season_key = season_for_month(year, month)
        totals = _Totals.from_arrays(actual, prediction)
        if not totals.rows:
            return
        self.overall.add(totals)
        self.monthly.setdefault((year, month), _Totals()).add(totals)
        self.seasonal.setdefault(season_key, _Totals()).add(totals)

    def records(self):
        """Include month coverage so partial seasons cannot look like full seasons."""
        records = []

        def append(aggregation, period, totals, months):
            records.append({
                "target": self.target,
                "split": self.split,
                "aggregation": aggregation,
                "period": period,
                "month_count": len(months),
                "months_present": ";".join(f"{year:04d}-{month:02d}" for year, month in months),
                "complete_season": len(months) == 3 if aggregation == "season" else None,
                **totals.metrics(),
            })

        months = sorted(self.monthly)
        append("overall", "all", self.overall, months)
        for year, month in months:
            append("month", f"{year:04d}-{month:02d}", self.monthly[(year, month)], [(year, month)])
        season_order = {"winter": 0, "spring": 1, "summer": 2, "autumn": 3}
        for key in sorted(self.seasonal, key=lambda key: (key[0], season_order[key[1]])):
            season_year, season = key
            covered = [month for month in months if season_for_month(*month) == key]
            append("season", f"{season_year:04d}-{season}", self.seasonal[key], covered)
        return records
