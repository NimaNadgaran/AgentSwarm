"""Run an arbitrary provider CSV using its per-agent protocol configuration."""

import argparse
import asyncio
from pathlib import Path

from examples.real_agents.csv_workflow import run_configured_csv


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path, help="path to the agent configuration CSV")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="validate routing without making network calls or requiring API keys",
    )
    args = parser.parse_args()
    asyncio.run(run_configured_csv(args.csv, dry_run=args.dry_run))


if __name__ == "__main__":
    main()
