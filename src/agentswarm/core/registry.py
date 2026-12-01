"""Thread-safe registry of execution agents."""

from os import PathLike
from threading import RLock
from typing import TextIO

from agentswarm.core.agent import Agent
from agentswarm.core.agent_csv import load_agents_csv


class AgentRegistry:
    """Store and retrieve agents by their stable identifiers."""

    def __init__(self) -> None:
        self._agents: dict[str, Agent] = {}
        self._lock = RLock()

    def register(self, agent: Agent) -> None:
        with self._lock:
            if agent.id in self._agents:
                raise ValueError(f"agent already registered: {agent.id}")
            self._agents[agent.id] = agent

    def register_csv(self, source: str | PathLike[str] | TextIO) -> tuple[Agent, ...]:
        """Load and atomically register agents from a CSV path or text stream."""
        agents = load_agents_csv(source)
        ids = [agent.id for agent in agents]
        if len(ids) != len(set(ids)):
            raise ValueError("agent CSV contains duplicate agent IDs")

        with self._lock:
            duplicates = set(ids).intersection(self._agents)
            if duplicates:
                raise ValueError(f"agent already registered: {min(duplicates)}")
            self._agents.update((agent.id, agent) for agent in agents)
        return agents

    def get(self, agent_id: str) -> Agent:
        with self._lock:
            try:
                return self._agents[agent_id]
            except KeyError:
                raise KeyError(f"unknown agent: {agent_id}") from None

    def remove(self, agent_id: str) -> Agent:
        with self._lock:
            try:
                return self._agents.pop(agent_id)
            except KeyError:
                raise KeyError(f"unknown agent: {agent_id}") from None

    def list(self, *, enabled_only: bool = False) -> tuple[Agent, ...]:
        with self._lock:
            agents = tuple(self._agents.values())
            if enabled_only:
                return tuple(agent for agent in agents if agent.enabled)
            return agents

    def __len__(self) -> int:
        with self._lock:
            return len(self._agents)
