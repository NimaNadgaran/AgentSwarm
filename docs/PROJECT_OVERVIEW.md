# AgentSwarm Project Overview

AgentSwarm is a flexible, extensible task scheduling and execution framework for AI agents and external API resources. It is inspired by operating-system process and thread management: developers register execution resources and submit independent jobs, while the framework schedules, executes, and monitors the work.

Each agent represents a resource with provider and model settings, credentials, capabilities, concurrency capacity, rate limits, costs, availability, and performance characteristics. Each job carries its payload, priority, requirements, deadline, retry policy, and execution state.

The scheduling system supports interchangeable policies, including FIFO, priority, round-robin, least-loaded, capability matching, cost optimization, weighted scheduling, deadline scheduling, and adaptive selection. The engine handles concurrent execution, resource limits, cancellation, retries, failure recovery, and result management.

AgentSwarm is provider-agnostic. Applications implement provider adapters for hosted APIs, custom services, or local models. Its Python core is an embeddable library; durable storage and distributed workers are opt-in. The architecture keeps extension points for custom providers, schedulers, storage, and monitoring integrations.

The longer-term technical direction allows a JavaScript/TypeScript SDK and an independent distributed service to build on the core. Those are future directions; this repository currently provides the Python library.

The project prioritizes reliability, efficient resource use, extensibility, and a clear developer experience. Applications define jobs and available resources; AgentSwarm decides how and when eligible work is dispatched.
