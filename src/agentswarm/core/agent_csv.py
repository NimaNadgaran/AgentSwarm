"""Load agent definitions from CSV files and uploaded text streams."""

import csv
from os import PathLike
from pathlib import Path
from typing import TextIO

from agentswarm.core.agent import Agent


_BASE_COLUMNS = {
    "id",
    "provider",
    "model",
    "name",
    "capabilities",
    "weight",
    "max_concurrency",
    "requests_per_minute",
    "tokens_per_minute",
    "cost_per_1k_tokens",
    "cost_limit",
    "enabled",
}
_INTEGER_COLUMNS = {
    "weight",
    "max_concurrency",
    "requests_per_minute",
    "tokens_per_minute",
}
_FLOAT_COLUMNS = {"cost_per_1k_tokens", "cost_limit"}


def load_agents_csv(source: str | PathLike[str] | TextIO) -> tuple[Agent, ...]:
    """Parse agents from a CSV path or an already-open text stream.

    Provider-specific settings use ``config.<key>`` columns and credentials use
    ``credentials.<key>`` columns. Their values are kept as strings.
    """
    if hasattr(source, "read"):
        return _parse_agents(source)

    with Path(source).open("r", encoding="utf-8-sig", newline="") as csv_file:
        return _parse_agents(csv_file)


def _parse_agents(csv_file: TextIO) -> tuple[Agent, ...]:
    reader = csv.DictReader(csv_file)
    if reader.fieldnames is None:
        raise ValueError("agent CSV is missing a header row")

    headers = [header.strip().lstrip("\ufeff").lower() for header in reader.fieldnames]
    if any(not header for header in headers):
        raise ValueError("agent CSV headers must not be empty")
    if len(set(headers)) != len(headers):
        raise ValueError("agent CSV contains duplicate headers")
    invalid_headers = []
    for header in headers:
        is_namespaced = (
            header.startswith("config.") and len(header) > len("config.")
        ) or (
            header.startswith("credentials.") and len(header) > len("credentials.")
        )
        if header not in _BASE_COLUMNS and not is_namespaced:
            invalid_headers.append(header)
    if invalid_headers:
        raise ValueError(f"unsupported agent CSV column(s): {', '.join(invalid_headers)}")
    if "provider" not in headers:
        raise ValueError("agent CSV must contain a provider column")

    agents: list[Agent] = []
    for row_number, raw_row in enumerate(reader, start=2):
        if raw_row.get(None):
            raise ValueError(f"agent CSV row {row_number} has more values than headers")
        row = {
            header: (raw_row.get(original) or "").strip()
            for header, original in zip(headers, reader.fieldnames)
        }
        if not any(row.values()):
            continue
        if not row.get("provider"):
            raise ValueError(f"agent CSV row {row_number} is missing provider")

        values: dict[str, object] = {"provider": row["provider"]}
        for column in ("id", "model", "name"):
            if row.get(column):
                values[column] = row[column]
        if row.get("capabilities"):
            values["capabilities"] = {
                capability.strip()
                for capability in row["capabilities"].split(";")
                if capability.strip()
            }
        for column in _INTEGER_COLUMNS | _FLOAT_COLUMNS:
            if row.get(column):
                try:
                    values[column] = (
                        int(row[column])
                        if column in _INTEGER_COLUMNS
                        else float(row[column])
                    )
                except ValueError:
                    raise ValueError(
                        f"agent CSV row {row_number} has an invalid {column} value"
                    ) from None
        if row.get("enabled"):
            normalized = row["enabled"].lower()
            if normalized not in {"true", "false", "1", "0", "yes", "no"}:
                raise ValueError(f"agent CSV row {row_number} has an invalid enabled value")
            values["enabled"] = normalized in {"true", "1", "yes"}

        config = {
            header.removeprefix("config."): value
            for header, value in row.items()
            if header.startswith("config.") and value
        }
        credentials = {
            header.removeprefix("credentials."): value
            for header, value in row.items()
            if header.startswith("credentials.") and value
        }
        if config:
            values["config"] = config
        if credentials:
            values["credentials"] = credentials

        try:
            agents.append(Agent(**values))
        except (TypeError, ValueError) as error:
            raise ValueError(f"invalid agent CSV row {row_number}: {error}") from None

    return tuple(agents)
