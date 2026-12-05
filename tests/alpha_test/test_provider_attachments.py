"""Attachment and failure-path coverage for the example HTTP providers."""

import json
import sys
import tempfile
import unittest
from io import BytesIO
from pathlib import Path
from urllib.error import HTTPError, URLError
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from agentswarm import Agent, Job
from examples.real_agents.providers import (
    AnthropicMessagesProvider,
    OpenAIChatCompletionsProvider,
    OpenAIResponsesProvider,
    _auth_headers,
    _post_json,
    _prompt,
)


class _FakeResponse:
    def __init__(self, payload: dict) -> None:
        self.payload = json.dumps(payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *_args) -> None:
        return None

    def read(self) -> bytes:
        return self.payload


class AttachmentPromptTests(unittest.TestCase):
    def setUp(self) -> None:
        self.agent = Agent(provider="test", model="model")

    def test_combines_prompt_and_four_labeled_chunks(self) -> None:
        chunks = [f"chunk body {index}" for index in range(1, 5)]
        prompt, instructions = _prompt(
            Job(payload={"prompt": "Summarize", "attachments": [{"name": "report.txt", "chunks": chunks}]}),
            self.agent,
        )
        self.assertTrue(prompt.startswith("Summarize"))
        self.assertIn("--- Attachment: report.txt ---", prompt)
        for index, chunk in enumerate(chunks, start=1):
            self.assertIn(f"[chunk {index}/4]\n{chunk}", prompt)
        self.assertEqual(instructions, "Answer in one concise sentence.")

    def test_reads_utf8_path_and_inline_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "notes.txt"
            path.write_text("café", encoding="utf-8")
            prompt, _ = _prompt(
                Job(payload={"attachments": [path, {"name": "inline", "text": "hello"}]}),
                self.agent,
            )
        self.assertIn("café", prompt)
        self.assertIn("hello", prompt)

    def test_rejects_bad_attachment_shapes_and_values(self) -> None:
        for attachments in ("one.txt", {"text": "bad"}, [object()]):
            with self.subTest(attachments=attachments):
                with self.assertRaisesRegex(ValueError, "attachments|attachment"):
                    _prompt(Job(payload={"attachments": attachments}), self.agent)
        for attachment in (
            {},
            {"text": 5},
            {"chunks": ["ok", 5]},
            {"path": "a.txt", "text": "ambiguous"},
            {"path": None},
        ):
            with self.subTest(attachment=attachment):
                with self.assertRaises(ValueError):
                    _prompt(Job(payload={"attachments": [attachment]}), self.agent)

    def test_path_failures_and_byte_limit_are_clear(self) -> None:
        with self.assertRaisesRegex(ValueError, "not found"):
            _prompt(Job(payload={"attachments": ["missing-file.txt"]}), self.agent)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "binary.txt"
            path.write_bytes(b"\xff\xfe")
            with self.assertRaisesRegex(ValueError, "not UTF-8"):
                _prompt(Job(payload={"attachments": [str(path)]}), self.agent)
            path.write_text("12345", encoding="utf-8")
            limited = Agent(provider="test", config={"max_attachment_bytes": 4})
            with self.assertRaisesRegex(ValueError, "max_attachment_bytes"):
                _prompt(Job(payload={"attachments": [str(path)]}), limited)
        limited = Agent(provider="test", config={"max_attachment_bytes": 4})
        with self.assertRaisesRegex(ValueError, "max_attachment_bytes"):
            _prompt(Job(payload={"attachments": [{"text": "12345"}]}), limited)
        with self.assertRaisesRegex(ValueError, "invalid Unicode"):
            _prompt(Job(payload={"attachments": [{"text": "\ud800"}]}), self.agent)

    def test_input_budget_requires_estimate_and_rejects_over_limit(self) -> None:
        limited = Agent(provider="test", config={"max_input_tokens": "200000"})
        with self.assertRaisesRegex(ValueError, "estimated_tokens is required"):
            _prompt(Job(payload="large"), limited)
        _prompt(Job(payload="fits", estimated_tokens=200000), limited)
        with self.assertRaisesRegex(ValueError, "exceeds.*max_input_tokens"):
            _prompt(Job(payload="too large", estimated_tokens=200001), limited)
        for config in ({"max_input_tokens": 0}, {"max_input_tokens": "nope"}):
            with self.subTest(config=config), self.assertRaisesRegex(
                ValueError, "positive integer|at least 1"
            ):
                _prompt(Job(payload="x", estimated_tokens=1), Agent(provider="test", config=config))
        with self.assertRaisesRegex(ValueError, "config.max_input_tokens.*positive integer"):
            _prompt(
                Job(payload="x", estimated_tokens=1),
                Agent(provider="test", config={"max_input_tokens": 2.5}),
            )

    def test_invalid_adapter_configuration_names_the_key(self) -> None:
        agent = Agent(
            provider="openai",
            credentials={"api_key": "key"},
            config={"headers_json": "{broken"},
        )
        with self.assertRaisesRegex(ValueError, "config.headers_json is invalid JSON.*line 1"):
            _auth_headers(agent, "key")


class AttachmentProviderRequestTests(unittest.TestCase):
    def setUp(self) -> None:
        self.chunks = [f"body-{index}" for index in range(1, 5)]
        self.job = Job(
            payload={"prompt": "Summarize the file", "attachments": [{"name": "four.txt", "chunks": self.chunks}]},
            estimated_tokens=2200,
        )
        self.responses_payload = {
            "id": "response-1",
            "output_text": "summary",
            "usage": {"input_tokens": 2000, "output_tokens": 20, "total_tokens": 2020},
        }

    def _agent(self, provider: str, **config) -> Agent:
        return Agent(
            provider=provider,
            model="large-context-model",
            credentials={"api_key": "test-secret"},
            config=config,
        )

    def test_all_supported_protocols_send_prompt_and_attachment(self) -> None:
        cases = (
            (OpenAIResponsesProvider, self._agent("openai", max_input_tokens=200_000), self.responses_payload, "https://api.openai.com/v1/responses"),
            (OpenAIChatCompletionsProvider, self._agent("openai", max_input_tokens=200_000), {"choices": [{"message": {"content": "summary"}}], "usage": {"prompt_tokens": 2000, "completion_tokens": 20, "total_tokens": 2020}}, "https://api.openai.com/v1/chat/completions"),
            (AnthropicMessagesProvider, self._agent("anthropic", max_input_tokens=200_000), {"id": "message-1", "content": [{"type": "text", "text": "summary"}], "usage": {"input_tokens": 2000, "output_tokens": 20}}, "https://api.anthropic.com/v1/messages"),
        )
        for provider_type, agent, response, expected_url in cases:
            with self.subTest(provider=provider_type.__name__):
                with patch("examples.real_agents.providers.urlopen", return_value=_FakeResponse(response)) as urlopen_mock:
                    result = provider_type()._execute_sync(self.job, agent)
                request = urlopen_mock.call_args.args[0]
                body = json.loads(request.data)
                self.assertEqual(request.full_url, expected_url)
                if "input" in body:
                    serialized = body["input"]
                elif "messages" in body:
                    serialized = str(body["messages"])
                else:
                    self.fail("provider request has no input field")
                self.assertIn("Summarize the file", serialized)
                self.assertIn("body-4", serialized)
                self.assertEqual(result.output["text"], "summary")
                self.assertEqual(result.usage["total_tokens"], 2020)


class ProviderTransportErrorTests(unittest.TestCase):
    def test_http_statuses_have_actionable_messages_without_response_body(self) -> None:
        for status, expected in (
            (413, "request is too large"),
            (429, "rate limit or quota was reached"),
            (400, "provider rejected the request"),
            (503, "temporarily unavailable"),
        ):
            error = HTTPError("https://example.invalid", status, "failed", {}, BytesIO(b"secret body"))
            with self.subTest(status=status), patch(
                "examples.real_agents.providers.urlopen", side_effect=error
            ):
                with self.assertRaisesRegex(RuntimeError, expected) as raised:
                    _post_json("https://example.invalid", {}, {}, 1)
                self.assertNotIn("secret body", str(raised.exception))

    def test_provider_error_fields_are_included_and_credentials_redacted(self) -> None:
        body = json.dumps({
            "error": {
                "type": "invalid_request_error",
                "code": "context_length_exceeded",
                "param": "input",
                "message": "Input is too long for this model; custom-private-secret",
            }
        }).encode("utf-8")
        error = HTTPError("https://example.invalid", 400, "failed", {}, BytesIO(body))
        with patch("examples.real_agents.providers.urlopen", side_effect=error):
            with self.assertRaises(RuntimeError) as raised:
                _post_json(
                    "https://example.invalid",
                    {
                        "Authorization": "Bearer private-test-secret",
                        "X-Custom": "custom-private-secret",
                    },
                    {},
                    1,
                )
        message = str(raised.exception)
        self.assertIn("context_length_exceeded", message)
        self.assertIn("param=input", message)
        self.assertIn("Input is too long for this model", message)
        self.assertNotIn("private-test-secret", message)
        self.assertNotIn("custom-private-secret", message)

    def test_connection_timeout_and_invalid_responses_are_reported(self) -> None:
        cases = (
            (URLError("offline"), "provider connection failed"),
            (URLError(TimeoutError("socket timeout")), "provider request timed out"),
            (TimeoutError(), "provider request timed out"),
        )
        for error, expected in cases:
            with self.subTest(error=error), patch(
                "examples.real_agents.providers.urlopen", side_effect=error
            ):
                with self.assertRaisesRegex(RuntimeError, expected):
                    _post_json("https://example.invalid", {}, {}, 1)
        for response, expected in ((b"not json", "invalid JSON"), (b"[]", "non-object")):
            fake = _FakeResponse({})
            fake.payload = response
            with self.subTest(response=response), patch(
                "examples.real_agents.providers.urlopen", return_value=fake
            ):
                with self.assertRaisesRegex(RuntimeError, expected):
                    _post_json("https://example.invalid", {}, {}, 1)


class ProviderResponseValidationTests(unittest.TestCase):
    def test_malformed_response_fields_name_the_exact_field(self) -> None:
        cases = (
            (
                OpenAIResponsesProvider,
                Agent(provider="openai", model="model", credentials={"api_key": "key"}),
                {"output_text": None, "output": "bad"},
                "OpenAI Responses field 'output' must be a list",
            ),
            (
                OpenAIChatCompletionsProvider,
                Agent(provider="openai", model="model", credentials={"api_key": "key"}),
                {"choices": [{"message": "bad"}]},
                r"choices\[0\]\.message must be an object",
            ),
            (
                AnthropicMessagesProvider,
                Agent(provider="anthropic", model="model", credentials={"api_key": "key"}),
                {"content": "bad"},
                "Anthropic Messages response field 'content' must be a list",
            ),
        )
        for provider_type, agent, response, expected in cases:
            with self.subTest(provider=provider_type.__name__), patch(
                "examples.real_agents.providers.urlopen", return_value=_FakeResponse(response)
            ):
                with self.assertRaisesRegex(RuntimeError, expected):
                    provider_type()._execute_sync(Job(payload="hello"), agent)

    def test_usage_fields_must_be_nonnegative_integers(self) -> None:
        agent = Agent(provider="openai", model="model", credentials={"api_key": "key"})
        for token_count in (-1, 1.5, True, "1.5"):
            response = {
                "choices": [{"message": {"content": "answer"}}],
                "usage": {"prompt_tokens": token_count},
            }
            with self.subTest(token_count=token_count), patch(
                "examples.real_agents.providers.urlopen", return_value=_FakeResponse(response)
            ):
                with self.assertRaisesRegex(RuntimeError, "prompt_tokens.*non-negative integer"):
                    OpenAIChatCompletionsProvider()._execute_sync(Job(payload="hello"), agent)
        for usage in ([], "invalid"):
            response = {
                "choices": [{"message": {"content": "answer"}}],
                "usage": usage,
            }
            with self.subTest(usage=usage), patch(
                "examples.real_agents.providers.urlopen", return_value=_FakeResponse(response)
            ):
                with self.assertRaisesRegex(RuntimeError, "usage.*must be an object"):
                    OpenAIChatCompletionsProvider()._execute_sync(Job(payload="hello"), agent)

    def test_invalid_token_and_timeout_config_fails_before_network(self) -> None:
        cases = (
            ({"max_output_tokens": 0}, "config.max_output_tokens must be at least 1"),
            ({"timeout_seconds": "soon"}, "config.timeout_seconds must be a positive number"),
        )
        for config, expected in cases:
            agent = Agent(
                provider="openai",
                model="model",
                credentials={"api_key": "key"},
                config=config,
            )
            with self.subTest(config=config), patch(
                "examples.real_agents.providers.urlopen"
            ) as urlopen_mock:
                with self.assertRaisesRegex(ValueError, expected):
                    OpenAIResponsesProvider()._execute_sync(Job(payload="hello"), agent)
                urlopen_mock.assert_not_called()


if __name__ == "__main__":
    unittest.main()
