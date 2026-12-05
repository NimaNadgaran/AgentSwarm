"""Small standard-library adapters for the two opt-in hosted API demos."""

import asyncio
import json
import os
import re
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
        max_input_tokens = _positive_config_int(agent, "max_input_tokens")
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
    max_bytes = _positive_config_int(agent, "max_attachment_bytes", 10_000_000)
    for index, attachment in enumerate(attachments, start=1):
        if isinstance(attachment, (str, os.PathLike)):
            attachment = {"path": os.fspath(attachment)}
        if not isinstance(attachment, Mapping):
            raise ValueError(f"attachment {index} must be a path or an object")
        name = str(attachment.get("name", f"attachment-{index}.txt"))
        provided_modes = [key for key in ("path", "text", "chunks") if key in attachment]
        if len(provided_modes) != 1:
            raise ValueError(
                f"attachment {name!r} must specify exactly one of path, text, or chunks; "
                f"received {', '.join(provided_modes) or 'none'}"
            )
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
            raw_path = attachment["path"]
            if isinstance(raw_path, os.PathLike):
                raw_path = os.fspath(raw_path)
            if not isinstance(raw_path, str) or not raw_path.strip():
                raise ValueError(f"attachment {name!r} path must be a non-empty string or Path")
            path = Path(raw_path)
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
        try:
            attachment_bytes = text.encode("utf-8")
        except UnicodeEncodeError:
            raise ValueError(f"attachment {name!r} contains invalid Unicode text") from None
        if len(attachment_bytes) > max_bytes:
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
        explanations = {
            400: "provider rejected the request; check the reported field, model limits, and request format",
            401: "provider authentication failed; verify the API key and authentication header",
            403: "provider denied access; verify account permissions, model access, and organization settings",
            404: "provider endpoint or model was not found; verify the base URL, endpoint path, and model name",
            408: "provider timed out waiting for the request; retry or increase timeout_seconds",
            413: "request is too large; split the attachment into smaller jobs or use a model with a larger context limit",
            422: "provider could not process the request; check the reported field and value",
            429: "provider rate limit or quota was reached; check account quota and retry after the provider's cooldown",
            500: "provider encountered an internal error; retry later",
            502: "provider gateway received an invalid upstream response; retry later",
            503: "provider is temporarily unavailable; retry later",
            504: "provider gateway timed out; retry later or increase timeout_seconds",
        }
        detail = explanations.get(
            error.code,
            "provider request failed; check the provider status and endpoint configuration",
        )
        provider_detail = _provider_error_detail(error, headers)
        if provider_detail:
            detail = f"{detail}. Provider detail: {provider_detail}"
        raise RuntimeError(f"{detail} (HTTP {error.code})") from None
    except URLError as error:
        reason = error.reason
        if isinstance(reason, (TimeoutError,)):
            raise RuntimeError(
                f"provider request timed out after {timeout:g} seconds; increase timeout_seconds or retry"
            ) from None
        reason_text = _redact_provider_detail(str(reason), headers)
        raise RuntimeError(
            f"provider connection failed ({type(reason).__name__}: {reason_text}); "
            "check the base URL, network connection, DNS, proxy, and TLS settings"
        ) from None
    except UnicodeDecodeError as error:
        raise RuntimeError(
            f"provider response is not valid UTF-8 (invalid byte at offset {error.start})"
        ) from None
    except json.JSONDecodeError as error:
        raise RuntimeError(
            f"provider returned invalid JSON (line {error.lineno}, column {error.colno})"
        ) from None
    except TimeoutError:
        raise RuntimeError("provider request timed out") from None
    if not isinstance(result, dict):
        raise RuntimeError(
            f"provider returned a non-object JSON response ({type(result).__name__})"
        )
    return result


def _positive_config_int(agent: Agent, key: str, default: int | None = None) -> int:
    value = agent.config.get(key, default)
    valid_integer = isinstance(value, int) and not isinstance(value, bool)
    valid_string = isinstance(value, str) and value.strip().isdecimal()
    if not valid_integer and not valid_string:
        raise ValueError(
            f"agent {agent.id!r} config.{key} must be a positive integer; "
            f"received {type(value).__name__}"
        )
    parsed = int(value)
    if parsed < 1:
        raise ValueError(f"agent {agent.id!r} config.{key} must be at least 1")
    return parsed


def _positive_timeout(agent: Agent) -> float:
    raw = agent.config.get("timeout_seconds", 45)
    if isinstance(raw, bool):
        raise ValueError(
            f"agent {agent.id!r} config.timeout_seconds must be a positive number"
        )
    try:
        timeout = float(raw)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(
            f"agent {agent.id!r} config.timeout_seconds must be a positive number"
        ) from None
    if not (0 < timeout < float("inf")):
        raise ValueError(
            f"agent {agent.id!r} config.timeout_seconds must be a finite positive number"
        )
    return timeout


def _provider_error_detail(error: HTTPError, headers: Mapping[str, str]) -> str:
    """Extract a short structured provider explanation without logging its raw body."""
    try:
        payload = json.loads(error.read().decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return ""
    if not isinstance(payload, Mapping):
        return ""
    detail = payload.get("error", payload)
    if not isinstance(detail, Mapping):
        return ""
    parts = []
    for key in ("type", "code", "param", "message"):
        value = detail.get(key)
        if isinstance(value, str) and value.strip():
            parts.append(f"{key}={_redact_provider_detail(value.strip(), headers)}")
    return "; ".join(parts)[:600]


def _redact_provider_detail(value: str, headers: Mapping[str, str]) -> str:
    redacted = value
    for name, secret in headers.items():
        if secret and name.lower() not in {"content-type", "anthropic-version"}:
            redacted = redacted.replace(secret, "[REDACTED]")
    redacted = re.sub(r"(?i)\bBearer\s+\S+", "Bearer [REDACTED]", redacted)
    redacted = re.sub(r"\bsk-[A-Za-z0-9_-]{8,}\b", "[REDACTED]", redacted)
    return redacted[:500]


def _response_usage(response: Mapping, provider_name: str) -> Mapping:
    usage = response.get("usage", {})
    if usage is None:
        usage = {}
    if not isinstance(usage, Mapping):
        raise RuntimeError(
            f"{provider_name} response field 'usage' must be an object; "
            f"received {type(usage).__name__}"
        )
    return usage


def _usage_count(usage: Mapping, keys: tuple[str, ...], provider_name: str) -> int:
    for key in keys:
        if key in usage:
            raw_count = usage[key]
            try:
                count = int(raw_count)
            except (TypeError, ValueError, OverflowError):
                raise RuntimeError(
                    f"{provider_name} response usage field {key!r} must be a non-negative integer"
                ) from None
            if (
                isinstance(raw_count, bool)
                or count < 0
                or isinstance(raw_count, float) and not raw_count.is_integer()
                or isinstance(raw_count, str) and not raw_count.strip().isdecimal()
            ):
                raise RuntimeError(
                    f"{provider_name} response usage field {key!r} must be a non-negative integer"
                )
            return count
    return 0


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
            "max_output_tokens": _positive_config_int(agent, "max_output_tokens", 120),
            "store": False,
        }
        reasoning_effort = agent.config.get("reasoning_effort")
        if reasoning_effort:
            body["reasoning"] = {"effort": str(reasoning_effort)}
        response = _post_json(
            f"{base_url.rstrip('/')}/responses",
            _auth_headers(agent, api_key),
            body,
            _positive_timeout(agent),
        )
        text = response.get("output_text")
        if text is not None and not isinstance(text, str):
            raise RuntimeError("OpenAI Responses field 'output_text' must be a string")
        if not text:
            output = response.get("output", [])
            if not isinstance(output, list):
                raise RuntimeError("OpenAI Responses field 'output' must be a list")
            text_parts = []
            for item_index, item in enumerate(output):
                if not isinstance(item, Mapping):
                    raise RuntimeError(
                        f"OpenAI Responses output[{item_index}] must be an object"
                    )
                content = item.get("content", [])
                if not isinstance(content, list):
                    raise RuntimeError(
                        f"OpenAI Responses output[{item_index}].content must be a list"
                    )
                for block_index, block in enumerate(content):
                    if not isinstance(block, Mapping):
                        raise RuntimeError(
                            f"OpenAI Responses output[{item_index}].content[{block_index}] must be an object"
                        )
                    if block.get("type") == "output_text":
                        block_text = block.get("text", "")
                        if not isinstance(block_text, str):
                            raise RuntimeError(
                                f"OpenAI Responses output[{item_index}].content[{block_index}].text must be a string"
                            )
                        text_parts.append(block_text)
            text = "\n".join(part for part in text_parts if part)
        if not text:
            raise RuntimeError("OpenAI response contained no text output")
        usage = _response_usage(response, "OpenAI Responses")
        input_tokens = _usage_count(usage, ("input_tokens",), "OpenAI Responses")
        output_tokens = _usage_count(usage, ("output_tokens",), "OpenAI Responses")
        total_tokens = _usage_count(usage, ("total_tokens",), "OpenAI Responses")
        return ProviderResult(
            output={"text": text, "model": agent.model},
            usage={
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "total_tokens": total_tokens or input_tokens + output_tokens,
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
            token_field: _positive_config_int(agent, "max_output_tokens", 120),
        }
        response = _post_json(
            f"{base_url.rstrip('/')}{path}",
            _auth_headers(agent, api_key),
            body,
            _positive_timeout(agent),
        )
        choices = response.get("choices", [])
        if choices is None:
            choices = []
        if not isinstance(choices, list):
            raise RuntimeError("Chat Completions response field 'choices' must be a list")
        first_choice = choices[0] if choices else {}
        if not isinstance(first_choice, Mapping):
            raise RuntimeError("Chat Completions response choices[0] must be an object")
        message = first_choice.get("message", {})
        if not isinstance(message, Mapping):
            raise RuntimeError("Chat Completions response choices[0].message must be an object")
        text = message.get("content", "")
        if isinstance(text, list):
            if not all(isinstance(part, Mapping) for part in text):
                raise RuntimeError("Chat Completions message content blocks must be objects")
            for part_index, part in enumerate(text):
                if "text" in part and not isinstance(part["text"], str):
                    raise RuntimeError(
                        f"Chat Completions message content[{part_index}].text must be a string"
                    )
            text = "".join(part.get("text", "") for part in text)
        if not isinstance(text, str):
            raise RuntimeError("Chat Completions message content must be text or text blocks")
        if not text:
            raise RuntimeError("chat-completions response contained no text output")
        usage = _response_usage(response, "Chat Completions")
        input_tokens = _usage_count(usage, ("prompt_tokens", "input_tokens"), "Chat Completions")
        output_tokens = _usage_count(usage, ("completion_tokens", "output_tokens"), "Chat Completions")
        total_tokens = _usage_count(usage, ("total_tokens",), "Chat Completions")
        return ProviderResult(
            output={"text": str(text), "model": agent.model},
            usage={
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "total_tokens": total_tokens or input_tokens + output_tokens,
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
        try:
            parsed = json.loads(str(extra_headers))
        except json.JSONDecodeError as error:
            raise ValueError(
                f"agent {agent.id!r} config.headers_json is invalid JSON "
                f"(line {error.lineno}, column {error.colno})"
            ) from None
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
            "max_tokens": _positive_config_int(agent, "max_output_tokens", 120),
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
            _positive_timeout(agent),
        )
        content = response.get("content", [])
        if not isinstance(content, list):
            raise RuntimeError("Anthropic Messages response field 'content' must be a list")
        if not all(isinstance(block, Mapping) for block in content):
            raise RuntimeError("Anthropic Messages response content blocks must be objects")
        for block_index, block in enumerate(content):
            if block.get("type") == "text" and not isinstance(block.get("text"), str):
                raise RuntimeError(
                    f"Anthropic Messages response content[{block_index}].text must be a string"
                )
        text = "\n".join(
            block.get("text", "")
            for block in content
            if block.get("type") == "text" and isinstance(block.get("text"), str)
        )
        if not text:
            raise RuntimeError("Anthropic response contained no text output")
        usage = _response_usage(response, "Anthropic Messages")
        input_tokens = _usage_count(usage, ("input_tokens",), "Anthropic Messages")
        output_tokens = _usage_count(usage, ("output_tokens",), "Anthropic Messages")
        return ProviderResult(
            output={"text": text, "model": agent.model},
            usage={
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "total_tokens": input_tokens + output_tokens,
            },
            metadata={"provider_response_id": response.get("id")},
        )
