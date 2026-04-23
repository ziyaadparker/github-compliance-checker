"""
Local runner: execute the full extract -> transform -> load pipeline
without Airflow. Handy for smoke-testing inside a pyenv virtualenv.

Usage::

    pyenv activate env311
    pip install -r requirements.txt
    python main.py

Environment variables honored are the same as the Airflow container
(see ``.env.example``).
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

# Let `python main.py` work regardless of cwd.
_PROJECT_ROOT = Path(__file__).resolve().parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from src.extract import run_extract  # noqa: E402
from src.load import run_load  # noqa: E402
from src.logger import get_logger  # noqa: E402
from src.transform import run_transform  # noqa: E402


def main() -> int:
    log = get_logger("scytale.main")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    log.info("Starting local pipeline run_id=%s", run_id)

    extract = run_extract(run_id=run_id)
    df, summary = run_transform(extract.output_path)
    load = run_load(df=df, summary=summary, run_id=run_id)

    print(
        json.dumps(
            {
                "run_id": run_id,
                "raw_path": extract.output_path,
                "parquet_path": load.parquet_path,
                "summary_path": load.summary_path,
                "summary": summary,
            },
            indent=2,
            default=str,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
