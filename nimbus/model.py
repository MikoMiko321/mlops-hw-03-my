import asyncio
import hashlib
import json
import os
import re
from time import monotonic

import httpx

from .common import CONFIG, LIMITS, PROMPTS, compact

STRING = {"type": "string"}
SERVICE = {"type": "string", "enum": ["upload", "auth", "search"]}
ARGUMENTS = {
    "search_knowledge": {"query": STRING},
    "get_account": {},
    "get_service_status": {"service_id": SERVICE},
    "get_ticket": {"ticket_id": STRING},
    "draft_ticket": {"service_id": SERVICE, "subject": STRING, "description": STRING},
    "remember": {"memory_key": STRING, "value": STRING},
}


def object_schema(properties):
    return {"type": "object", "additionalProperties": False, "required": list(properties),
            "properties": properties}


PLAN_SCHEMA = object_schema({"calls": {"type": "array", "items": {"anyOf": [
    object_schema({"name": {"type": "string", "enum": [name]}, "arguments": object_schema(args)})
    for name, args in ARGUMENTS.items()
]}}})



class Failure(Exception):
    def __init__(self, code, retryable=False, delay=0):
        self.code = code
        self.retryable = retryable
        self.delay = delay
        super().__init__(code)


def check(response):
    if response.is_success:
        return
    code = response.status_code
    delay = response.headers.get("retry-after", "")
    raise Failure(f"upstream_{code}", code == 429 or code >= 500, float(delay) if delay.isdecimal() else 0)


def elapsed(start):
    return round((monotonic() - start) * 1000, 2)


def terms(text):
    return {word[:7] for word in re.findall(r"[a-zа-яё0-9]+", text.lower()) if len(word) > 2}


def fake_vector(text):
    values = [0.0] * 1024
    for token in terms(text):
        index = int.from_bytes(hashlib.blake2b(token.encode(), digest_size=4).digest(), "big") % len(values)
        values[index] += 1.0
    if not any(values):
        values[0] = 1.0
    return values


def fake_plan(context, fault):
    text = context["text"].lower()
    if fault == "invalid_tool":
        return {"calls": [{"name": "get_account", "tenant_id": "borealis"}]}
    if fault == "step_limit":
        return {"calls": [{"name": "get_account"}] * 10}
    if fault == "repeat_tool":
        return {"calls": [{"name": "get_account"}] * 2}
    calls = []
    service = next((name for pattern, name in (("вход|авториз|auth", "auth"), ("поиск|search", "search"),
                                                ("загруз|upload", "upload")) if re.search(pattern, text)), None)
    ticket = re.search(r"\bt\d+\b", text)
    if text.startswith("запомни ") and ":" in text:
        name, value = context["text"][8:].split(":", 1)
        calls.append({"name": "remember", "memory_key": name.strip(), "value": value.strip()})
    elif ticket:
        calls.append({"name": "get_ticket", "ticket_id": ticket[0].upper()})
    elif re.search(r"подготовь.*обращение|измени текст|составь.*обращение", text):
        old = context.get("draft") or {}
        calls.append({"name": "draft_ticket", "service_id": service or old.get("service_id", "upload"),
                      "subject": old.get("subject", "Проблема NimbusDesk"), "description": context["text"]})
    elif service and re.search(r"сейчас|сбой|работает|работал|доступен", text):
        calls += [{"name": "get_account"}, {"name": "get_service_status", "service_id": service}]
    elif re.search(r"наш тариф|фактический тариф|действующий тариф", text):
        calls.append({"name": "get_account"})
    elif not re.search(r"вспомни|просил|заметку я|помнишь|^да$", text):
        calls.append({"name": "search_knowledge", "query": context["text"]})
    return {"calls": calls}


class Model:
    def __init__(self, provider, trace, fault=None):
        self.provider = provider
        self.settings = CONFIG[provider]
        self.trace = trace
        self.fault = fault
        self.attempts = 0
        self.openai = provider == "openai"
        self.mock = provider == "mock"
        self.url = ("https://api.openai.com/v1" if self.openai else
                    os.getenv("OLLAMA_URL", "http://host.docker.internal:11435"))
        self.headers = {"Authorization": f"Bearer {os.getenv('OPENAI_API_KEY', '')}"} if self.openai else {}

    @property
    def index(self):
        return f"{self.provider}/{self.settings['embedding']}/{self.settings['dimensions']}"

    @property
    def identity(self):
        return self.settings["model"]

    def client(self):
        return httpx.AsyncClient(base_url=self.url, headers=self.headers, timeout=LIMITS["provider_timeout"])

    async def availability(self):
        if self.openai and not os.getenv("OPENAI_API_KEY"):
            return {"status": "missing_key"}
        async with self.client() as client:
            route = f"/models/{self.identity}" if self.openai else "/api/tags"
            response = await client.get(route, timeout=4)
            check(response)
            payload = response.json()
            if not self.openai:
                names = {row["name"] for row in payload["models"]}
                if not {self.identity, self.settings["embedding"]} <= names:
                    return {"status": "missing_models", "installed": sorted(names)}
            return {"status": "ok", "provider": self.provider, "model": self.identity,
                    "model_digests": {row["name"]: row["digest"] for row in payload.get("models", [])
                                      if row["name"] in (self.identity, self.settings["embedding"])}}

    def usage(self, span, input_tokens, output_tokens=0, cached=0, embedding=False):
        span.update(input_tokens=input_tokens, output_tokens=output_tokens, cached_input_tokens=cached)
        if input_tokens is None or output_tokens is None:
            span["cost_status"] = "usage_unavailable"
        elif self.openai:
            prices = self.settings
            amount = input_tokens * prices["embedding_usd_m"] if embedding else (
                (input_tokens - cached) * prices["input_usd_m"] + cached * prices["cached_usd_m"] +
                output_tokens * prices["output_usd_m"])
            span.update(cost_usd=amount / 1_000_000, cost_status="estimated_from_usage")
        else:
            span["cost_status"] = "local_hardware" if not self.mock else "fixture"

    async def embed(self, texts, kind):
        for retry in range(LIMITS["retries"] + 1):
            span = {"stage": "embedding", "kind": kind, "model": self.settings["embedding"], "retry": retry}
            self.trace["spans"].append(span)
            start = monotonic()
            try:
                if self.mock:
                    vectors = [fake_vector(text) for text in texts]
                    self.usage(span, None)
                else:
                    if self.openai and not os.getenv("OPENAI_API_KEY"):
                        raise Failure("missing_key")
                    payload = {"model": self.settings["embedding"], "input": texts}
                    if self.openai:
                        payload["dimensions"] = self.settings["dimensions"]
                    async with self.client() as client:
                        response = await client.post("/embeddings" if self.openai else "/api/embed", json=payload)
                        check(response)
                        result = response.json()
                    if self.openai:
                        vectors = [row["embedding"] for row in sorted(result["data"], key=lambda row: row["index"])]
                        tokens = result.get("usage", {}).get("prompt_tokens")
                    else:
                        vectors = result["embeddings"]
                        tokens = result.get("prompt_eval_count")
                    self.usage(span, tokens, embedding=True)
                if len(vectors) != len(texts) or any(len(vec) != self.settings["dimensions"] for vec in vectors):
                    raise Failure("embedding_shape")
                span["state"] = "ok"
                return vectors
            except (httpx.RequestError, Failure) as caught:
                error = caught if isinstance(caught, Failure) else Failure("embedding_transport", True)
                span.update(state="error", error=error.code, cost_status="usage_unavailable")
                if not error.retryable or retry >= LIMITS["retries"]:
                    raise error from caught
                await asyncio.sleep(max(0.2 * (2 ** retry), min(error.delay, LIMITS["seconds"])))
            finally:
                span["ms"] = elapsed(start)

    async def plan(self, context):
        text = "".join([part async for part in self.complete("plan", context)])
        try:
            return json.loads(text)
        except ValueError as error:
            raise Failure("invalid_plan_json") from error

    async def complete(self, phase, context):
        max_tokens = LIMITS[f"{phase}_tokens"]
        config = CONFIG["versions"][self.trace.get("config", "baseline")]
        prompt_key = config["plan_prompt"] if phase == "plan" else phase
        messages = [{"role": "system", "content": PROMPTS[prompt_key]},
                    {"role": "user", "content": compact(context)}]
        if len(compact(messages).encode()) > LIMITS["input_bytes"]:
            raise Failure("input_budget")
        knobs = ({"reasoning_effort": self.settings["reasoning_effort"]} if self.openai else
                 {key: self.settings[key] for key in ("temperature", "seed", "context") if key in self.settings})
        for retry in range(LIMITS["retries"] + 1):
            if self.attempts >= LIMITS["model_attempts"]:
                raise Failure("model_budget")
            self.attempts += 1
            span = dict(stage="llm", phase=phase, model=self.identity, prompt=PROMPTS["version"],
                        prompt_key=prompt_key, retry=retry, max_output_tokens=max_tokens, parameters=knobs,
                        state="cancelled",
                        cost_status="usage_unavailable")
            self.trace["spans"].append(span)
            start = monotonic()
            emitted = False
            try:
                if self.mock:
                    if self.fault in {"model_429", "model_5xx", "model_timeout"} and retry == 0 and phase == "plan":
                        raise Failure({"model_429": "upstream_429", "model_5xx": "upstream_503",
                                       "model_timeout": "model_timeout"}[self.fault], True)
                    if self.fault == "slow_stream" and phase == "answer":
                        yield "Начало "
                        await asyncio.sleep(20)
                    content = (compact(fake_plan(context, self.fault)) if phase == "plan"
                               else self.fixture_reply(context))
                    self.usage(span, None)
                    span["ttft_ms"] = elapsed(start)
                    yield content
                else:
                    if self.openai and not os.getenv("OPENAI_API_KEY"):
                        raise Failure("missing_key")
                    async for content in self.remote(phase, messages, max_tokens, span):
                        if not content:
                            continue
                        if not emitted:
                            span["ttft_ms"] = elapsed(start)
                        emitted = True
                        yield content
                span["state"] = "ok"
                return
            except (httpx.RequestError, Failure) as caught:
                error = caught if isinstance(caught, Failure) else Failure(
                    "model_timeout" if isinstance(caught, httpx.TimeoutException) else "model_transport", True)
                span.update(state="error", error=error.code)
                if (emitted and phase == "answer") or not error.retryable or retry >= LIMITS["retries"]:
                    raise error from caught
                await asyncio.sleep(max(0.2 * (2 ** retry), min(error.delay, LIMITS["seconds"])))
            finally:
                span["ms"] = elapsed(start)

    async def remote(self, phase, messages, max_tokens, span):
        params = {"model": self.identity, "messages": messages, "stream": True}
        if self.openai:
            params.update(max_completion_tokens=max_tokens, stream_options={"include_usage": True},
                          reasoning_effort=self.settings["reasoning_effort"])
            if phase == "plan":
                params["response_format"] = {"type": "json_schema", "json_schema": {
                    "name": "plan", "strict": True, "schema": PLAN_SCHEMA}}
        else:
            params.update(think=False, keep_alive="20m", options=dict(
                num_ctx=self.settings["context"], num_predict=max_tokens,
                temperature=self.settings["temperature"], seed=self.settings["seed"]))
            if phase == "plan":
                params["format"] = PLAN_SCHEMA
        ended = False
        truncated = False
        async with self.client() as client, client.stream(
            "POST", "/chat/completions" if self.openai else "/api/chat", json=params
        ) as response:
            check(response)
            async for line in response.aiter_lines():
                if self.openai:
                    if not line.startswith("data: "):
                        continue
                    raw = line[6:]
                    if raw == "[DONE]":
                        ended = True
                        break
                    event = json.loads(raw)
                    usage = event.get("usage")
                    if usage:
                        self.usage(span, usage.get("prompt_tokens"), usage.get("completion_tokens"),
                                   (usage.get("prompt_tokens_details") or {}).get("cached_tokens", 0))
                    for choice in event.get("choices", []):
                        delta = choice["delta"]
                        if delta.get("refusal") or choice.get("finish_reason") == "content_filter":
                            raise Failure("model_refusal")
                        truncated |= choice.get("finish_reason") == "length"
                        yield delta.get("content")
                elif line:
                    event = json.loads(line)
                    if "error" in event:
                        raise Failure("ollama_stream_error", True)
                    yield event.get("message", {}).get("content")
                    if event.get("done"):
                        ended = True
                        truncated = event.get("done_reason") == "length"
                        self.usage(span, event.get("prompt_eval_count"), event.get("eval_count"))
        if not ended:
            raise Failure("incomplete_model_stream", True)
        if truncated:
            raise Failure("output_budget")

    @staticmethod
    def fixture_reply(context):
        parts = [str(tool.get("result") or "Сведения недоступны.") for tool in context["tools"]]
        parts += [fact["value"] for fact in context["memory"]]
        for item in context.get("sources", [])[:1]:
            parts.append(f'{item["text"]} [{item["citation"]}]')
        if context.get("draft"):
            parts.append("Черновик требует отдельного подтверждения.")
        return " ".join(parts) or "В предоставленных данных ответа нет."
