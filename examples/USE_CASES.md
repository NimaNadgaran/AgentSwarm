# AgentSwarm Workflow Projects

These runnable projects demonstrate complete scheduling and execution workflows. The first five use simulated providers, make no network requests, and normally run for about one minute each. CSV-backed projects make one request per enabled agent when run against real APIs.

Run from the repository root after `python -m pip install -e .`.

## Five simulated production workflows

| Project | Run command | Workflow demonstrated |
| --- | --- | --- |
| Incident fallback | `python -m examples.use_cases.01_incident_fallback` | Priority and deadline-aware incident triage, transient provider failures, retry, per-agent circuit breaking, fallback, and live monitoring. |
| Adaptive review batch | `python -m examples.use_cases.02_adaptive_cost_quality` | Adaptive choice from cost, observed latency/reliability, weights, deadlines, aging, and cost accounting. |
| Rate and capacity surge | `python -m examples.use_cases.03_rate_capacity_health` | RPM/TPM controls, health-based exclusion and recovery, live capacity changes, maintenance availability, queued-job cancellation, and live dashboard. |
| Restart recovery | `python -m examples.use_cases.04_restart_recovery` | SQLite persistence, a simulated crashed worker, expired lease recovery, retry state, and post-run inspection. |
| Shared workers | `python -m examples.use_cases.05_shared_workers` | Two engine instances sharing a transactional queue, worker leases, idempotent submission, and duplicate-execution checks. |

To smoke-test these simulations quickly, set `AGENTSWARM_DEMO_DELAY_SCALE=0.001`. The rate-control example also raises its simulated RPM allowance in this mode so it does not sleep for a real minute-long rate window. The default workload restores realistic pacing and limits. Persistent example databases are written below `var/use_cases/`; set `AGENTSWARM_DEMO_DATA_DIR` to choose another location.

## CSV-backed API workflows

Each CSV configures two separate agents, and each row has a unique `task:*` capability. The workflow creates one small prompt per row and requires that capability, so the registry routes each job to its intended model. The files contain blank `credentials.api_key` cells; keep keys in environment variables or a secret manager.

| Provider project | CSV | Run command | Credential |
| --- | --- | --- | --- |
| OpenAI Responses | `examples/real_agents/agents_openai.csv` | `python -m examples.real_agents.run_openai_csv` | `OPENAI_API_KEY` |
| Anthropic Messages | `examples/real_agents/agents_anthropic.csv` | `python -m examples.real_agents.run_anthropic_csv` | `ANTHROPIC_API_KEY` |
| OpenAI Chat Completions-compatible endpoint or gateway | Your CSV | `python -m examples.real_agents.run_csv path/to/agents.csv` | `<PROVIDER>_API_KEY` or `config.api_key_env` |

For a no-network routing check, append `--dry-run` to any command. For a generic CSV, set `provider`, `model`, `capabilities`, and `config.base_url`; `config.api_protocol` defaults to `chat_completions`. Use `openai_responses` or `anthropic_messages` for those protocols. Configure gateways with `config.api_key_header`, `config.api_key_prefix`, `config.endpoint_path`, `config.headers_json`, or `config.api_key_env` as needed. Prefer environment variables or a secret manager over storing keys in CSV files.

Example row for an OpenAI-compatible gateway:

```csv
id,provider,model,capabilities,config.base_url,config.api_protocol,config.api_key_env,credentials.api_key
worker,gapgpt,qwen-model,text;task:summary,https://gateway.example/v1,chat_completions,GAPGPT_API_KEY,
```

Run the file with:

```powershell
$env:GAPGPT_API_KEY = "your-key"
python -m examples.real_agents.run_csv path\to\agents.csv
```

For the GapGPT alpha agent list in this repository, run:

```powershell
$env:GAPGPT_API_KEY = "your-key"
python -m examples.real_agents.run_csv tests/alpha_test/agents_list.csv
```

The runner creates one request per CSV row. `chat_completions` works with services implementing the OpenAI Chat Completions request and response shape; a URL alone cannot adapt a proprietary protocol. Add a `BaseProvider` implementation for providers with other protocols. PowerShell example for OpenAI Responses:

```powershell
$env:OPENAI_API_KEY = "your-key"
python -m examples.real_agents.run_openai_csv
```

Use your account's available model identifiers and update each CSV row to match. For an organization-scoped Anthropic key, set `config.workspace_id` in that CSV to the required workspace ID. See the official [OpenAI Responses API](https://developers.openai.com/api/docs/guides/text) and [model catalog](https://developers.openai.com/api/docs/models), plus Anthropic's [Messages API](https://platform.claude.com/docs/en/api/messages) and [model catalog](https://platform.claude.com/docs/en/about-claude/models/overview), when updating provider configuration. The sample prices are rough blended estimates for AgentSwarm's single `cost_per_1k_tokens` field, not provider billing guarantees. Real requests can incur charges. The examples use only the Python standard library for HTTP calls and do not print credentials or raw HTTP error bodies.
