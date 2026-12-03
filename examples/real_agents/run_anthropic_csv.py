"""Run one small task per Anthropic agent configured in agents_anthropic.csv."""

import asyncio
from pathlib import Path

from examples.real_agents.csv_workflow import parse_dry_run, run_csv_workflow
from examples.real_agents.providers import AnthropicMessagesProvider


async def main() -> None:
    await run_csv_workflow(
        Path(__file__).with_name("agents_anthropic.csv"),
        "anthropic",
        AnthropicMessagesProvider(),
        "ANTHROPIC_API_KEY",
        dry_run=parse_dry_run(),
    )


if __name__ == "__main__":
    asyncio.run(main())
