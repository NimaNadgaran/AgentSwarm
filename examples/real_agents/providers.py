"""Small standard-library adapters for the two opt-in hosted API demos."""

import asyncio
import json
import os
from collections.abc import Mapping
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from agentswarm import Agent, Job, ProviderResult
from agentswarm.providers import BaseProvider


def _prompt(job: Job, agent: Agent) -> tuple[str, str]:
    payload = job.payload
    if isinstance(payload, Mapping):
        prompt = payload.get("prompt", payload.get("task", ""))
        instructions = payload.get("instructions", "Answer in one concise sentence.")
        attachments = payload.get("attachments", ())
    else:
        prompt = payload
        instructions = "Answer in one concise sentence."
        attachments = ()

    if isinstance(attachments, (str, bytes, Mapping)) or not isinstance(
        attachments, (list, tuple)
    ):
        raise ValueError("payload.attachments must be a list of text attachments")
    max_input_tokens = agent.config.get("max_input_tokens")
    if max_input_tokens is not None:
        try:
            max_input_tokens = int(max_input_tokens)
        except (TypeError, ValueError):
            raise ValueError("agent config.max_input_tokens must be a positive integer") from None
        if max_input_tokens < 1:
            raise ValueError("agent config.max_input_tokens must be a positive integer")
        if job.estimated_tokens is None:
            raise ValueError(
                "job.estimated_tokens is required when agent config.max_input_tokens is set"
            )
        if job.estimated_tokens > max_input_tokens:
            raise ValueError(
                f"estimated request ({job.estimated_tokens} tokens) exceeds this agent's "
                f"max_input_tokens ({max_input_tokens}); split the attachment into smaller jobs"
            )

    sections = [str(prompt)]
    max_bytes = int(agent.config.get("max_attachment_bytes", 10_000_000))
    if max_bytes < 1:
        raise ValueError("agent config.max_attachment_bytes must be positive")
    for index, attachment in enumerate(attachments, start=1):
        if isinstance(attachment, str):
            attachment = {"path": attachment}
        if not isinstance(attachment, Mapping):
            raise ValueError(f"attachment {index} must be a path or an object")
        name = str(attachment.get("name", f"attachment-{index}.txt"))
        chunks = attachment.get("chunks")
        if chunks is not None:
            if not isinstance(chunks, (list, tuple)) or not all(
                isinstance(chunk, str) for chunk in chunks
            ):
                raise ValueError(f"attachment {name!r} chunks must be a list of strings")
            text = "\n\n".join(
                f"[chunk {chunk_index}/{len(chunks)}]\n{chunk}"
                for chunk_index, chunk in enumerate(chunks, start=1)
            )
        elif "text" in attachment:
            text = attachment["text"]
            if not isinstance(text, str):
                raise ValueError(f"attachment {name!r} text must be a string")
        elif "path" in attachment:
            path = Path(str(attachment["path"]))
            try:
                if path.stat().st_size > max_bytes:
                    raise ValueError(
                        f"attachment {name!r} exceeds max_attachment_bytes ({max_bytes})"
                    )
                text = path.read_text(encoding="utf-8")
            except FileNotFoundError:
                raise ValueError(f"attachment file not found: {path}") from None
            except UnicodeDecodeError:
                raise ValueError(f"attachment file is not UTF-8 text: {path}") from None
            except OSError as error:
                raise ValueError(
                    f"could not read attachment {path} ({type(error).__name__})"
                ) from None
        else:
            raise ValueError(f"attachment {name!r} must include path, text, or chunks")
        if len(text.encode("utf-8")) > max_bytes:
            raise ValueError(f"attachment {name!r} exceeds max_attachment_bytes ({max_bytes})")
        sections.append(f"\n\n--- Attachment: {name} ---\n{text}")
    return "".join(sections), str(instructions)


def _post_json(url: str, headers: Mapping[str, str], body: Mapping, timeout: float) -> dict:
    request = Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={**headers, "Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urlopen(request, timeout=timeout) as response:
            result = json.loads(response.read().decode("utf-8"))
    except HTTPError as error:
        if error.code == 413:
            detail = "request is too large; split the attachment into smaller jobs"
        elif error.code == 429:
            detail = "rate limit reached; retry after the provider's cooldown"
        elif error.code in (400, 422):
            detail = "provider rejected the request; check model limits and request format"
        else:
            detail = "provider request failed"
        raise RuntimeError(f"{detail} (HTTP {error.code})") from None
    except URLError as error:
        raise RuntimeError(
            f"provider connection failed ({type(error.reason).__name__})"
        ) from None
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise RuntimeError("provider returned an invalid JSON response") from None
    except TimeoutError:
        raise RuntimeError("provider request timed out") from None
    if not isinstance(result, dict):
        raise RuntimeError("provider returned a non-object JSON response")
    return result


class OpenAIResponsesProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        return await asyncio.to_thread(self._execute_sync, job, agent)

    @staticmethod
    def _execute_sync(job: Job, agent: Agent) -> ProviderResult:
        api_key = _api_key(agent)
        prompt, instructions = _prompt(job, agent)
        base_url = str(agent.config.get("base_url", "https://api.openai.com/v1"))
        body = {
            "model": agent.model,
            "instructions": instructions,
            "input": prompt,
            "max_output_tokens": int(agent.config.get("max_output_tokens", 120)),
            "store": False,
        }
        reasoning_effort = agent.config.get("reasoning_effort")
        if reasoning_effort:
            body["reasoning"] = {"effort": str(reasoning_effort)}
        response = _post_json(
            f"{base_url.rstrip('/')}/responses",
            _auth_headers(agent, api_key),
            body,
            float(agent.config.get("timeout_seconds", 45)),
        )
        text = response.get("output_text")
        if not text:
            text_parts = [
                block.get("text", "")
                for item in response.get("output", [])
                for block in item.get("content", [])
                if block.get("type") == "output_text"
            ]
            text = "\n".join(part for part in text_parts if part)
        if not text:
            raise RuntimeError("OpenAI response contained no text output")
        usage = response.get("usage") or {}
        return ProviderResult(
            output={"text": text, "model": agent.model},
            usage={
                key: int(usage.get(key, 0))
                for key in ("input_tokens", "output_tokens", "total_tokens")
            },
            metadata={"provider_response_id": response.get("id")},
        )


class OpenAIChatCompletionsProvider(BaseProvider):
    """Adapter for OpenAI Chat Completions compatible APIs and gateways."""

    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        return await asyncio.to_thread(self._execute_sync, job, agent)

    @staticmethod
    def _execute_sync(job: Job, agent: Agent) -> ProviderResult:
        config = agent.config
        api_key = _api_key(agent)
        prompt, instructions = _prompt(job, agent)
        base_url = str(config.get("base_url", "https://api.openai.com/v1"))
        path = str(config.get("endpoint_path", "/chat/completions"))
        if not path.startswith("/"):
            path = "/" + path
        token_field = str(config.get("max_tokens_field", "max_tokens"))
        body = {
            "model": agent.model,
            "messages": [
                {"role": "system", "content": instructions},
                {"role": "user", "content": prompt},
            ],
            token_field: int(config.get("max_output_tokens", 120)),
        }
        response = _post_json(
            f"{base_url.rstrip('/')}{path}",
            _auth_headers(agent, api_key),
            body,
            float(config.get("timeout_seconds", 45)),
        )
        choices = response.get("choices") or []
        message = choices[0].get("message", {}) if choices else {}
        text = message.get("content", "")
        if isinstance(text, list):
            text = "".join(
                part.get("text", "") for part in text if isinstance(part, dict)
            )
        if not text:
            raise RuntimeError("chat-completions response contained no text output")
        usage = response.get("usage") or {}
        input_tokens = int(usage.get("prompt_tokens", usage.get("input_tokens", 0)))
        output_tokens = int(usage.get("completion_tokens", usage.get("output_tokens", 0)))
        return ProviderResult(
            output={"text": str(text), "model": agent.model},
            usage={
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "total_tokens": int(usage.get("total_tokens", input_tokens + output_tokens)),
            },
            metadata={"provider_response_id": response.get("id")},
        )


class ConfiguredHTTPProvider(BaseProvider):
    """Dispatch to a common chat API protocol selected per CSV row."""

    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        protocol = str(agent.config.get("api_protocol", "chat_completions")).lower()
        adapters = {
            "chat_completions": OpenAIChatCompletionsProvider,
            "openai_chat_completions": OpenAIChatCompletionsProvider,
            "openai_responses": OpenAIResponsesProvider,
            "responses": OpenAIResponsesProvider,
            "anthropic_messages": AnthropicMessagesProvider,
            "messages": AnthropicMessagesProvider,
        }
        adapter = adapters.get(protocol)
        if adapter is None:
            raise ValueError(
                f"unsupported api_protocol {protocol!r}; choose chat_completions, "
                "openai_responses, or anthropic_messages, or implement a custom BaseProvider"
            )
        return await adapter().execute(job, agent)


def _api_key(agent: Agent) -> str:
    direct = agent.credentials.get("api_key", "")
    env_name = str(
        agent.config.get("api_key_env", f"{agent.provider.upper().replace('-', '_')}_API_KEY")
    )
    key = direct or os.getenv(env_name, "")
    if not key:
        raise ValueError(
            f"agent {agent.id!r} has no credentials.api_key and environment variable "
            f"{env_name} is unset"
        )
    return key


def _auth_headers(agent: Agent, api_key: str) -> dict[str, str]:
    config = agent.config
    header_name = str(config.get("api_key_header", "Authorization"))
    prefix = str(config.get("api_key_prefix", "Bearer "))
    headers = {header_name: f"{prefix}{api_key}"}
    if config.get("organization"):
        headers["OpenAI-Organization"] = str(config["organization"])
    if config.get("project"):
        headers["OpenAI-Project"] = str(config["project"])
    extra_headers = config.get("headers_json")
    if extra_headers:
        parsed = json.loads(str(extra_headers))
        if not isinstance(parsed, dict) or not all(
            isinstance(k, str) and isinstance(v, str) for k, v in parsed.items()
        ):
            raise ValueError("config.headers_json must be a JSON object of string headers")
        headers.update(parsed)
    return headers


class AnthropicMessagesProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        return await asyncio.to_thread(self._execute_sync, job, agent)

    @staticmethod
    def _execute_sync(job: Job, agent: Agent) -> ProviderResult:
        api_key = _api_key(agent)
        prompt, instructions = _prompt(job, agent)
        base_url = str(agent.config.get("base_url", "https://api.anthropic.com/v1"))
        body = {
            "model": agent.model,
            "system": instructions,
            "messages": [{"role": "user", "content": prompt}],
            "max_tokens": int(agent.config.get("max_output_tokens", 120)),
        }
        headers = _auth_headers(agent, api_key)
        headers["anthropic-version"] = str(agent.config.get("api_version", "2023-06-01"))
        workspace_id = agent.config.get("workspace_id")
        if workspace_id:
            headers["anthropic-workspace-id"] = str(workspace_id)
        response = _post_json(
            f"{base_url.rstrip('/')}{str(agent.config.get('endpoint_path', '/messages'))}",
            headers,
            body,
            float(agent.config.get("timeout_seconds", 45)),
        )
        text = "\n".join(
            block.get("text", "")
            for block in response.get("content", [])
            if block.get("type") == "text" and block.get("text")
        )
        if not text:
            raise RuntimeError("Anthropic response contained no text output")
        usage = response.get("usage") or {}
        input_tokens = int(usage.get("input_tokens", 0))
        output_tokens = int(usage.get("output_tokens", 0))
        return ProviderResult(
            output={"text": text, "model": agent.model},
            usage={
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "total_tokens": input_tokens + output_tokens,
            },
            metadata={"provider_response_id": response.get("id")},
        )
