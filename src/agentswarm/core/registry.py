"""Thread-safe registry of execution agents."""

from threading import RLock

from agentswarm.core.agent import Agent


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
