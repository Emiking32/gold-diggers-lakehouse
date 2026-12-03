"""Check expected landing files before a daily run."""

import os
import sys
from datetime import date
from pathlib import Path


def required_files(day: date) -> list[str]:
    files = [
        "clients/clients.csv",
        "projects/projects.csv",
        "survey_questions/survey_questions.json",
        f"employees/date={day}/part-000.csv",
        f"timesheets/date={day}/part-000.parquet",
        f"invoices/date={day}/part-000.jsonl",
        f"expenses/date={day}/part-000.csv",
        f"crm_events/date={day}/part-000.jsonl",
    ]
    if date(2026, 1, 9) <= day <= date(2026, 1, 16):
        files.append(f"employee_surveys/date={day}/part-000.jsonl")
    return files


if __name__ == "__main__":
    root = Path(os.environ.get("LANDING_ROOT", "./data/landing"))
    missing = [
        name
        for name in required_files(date.fromisoformat(sys.argv[1]))
        if not (root / name).is_file()
    ]
    if missing:
        sys.exit("Missing landing files: " + ", ".join(missing))
