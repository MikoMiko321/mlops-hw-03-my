import argparse
import json
import os
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4


def settings():
    config = {}
    for name in (".env", ".local/tokens.env"):
        path = Path(name)
        if path.is_file():
            config.update(dict(line.split("=", 1) for line in path.read_text().splitlines()
                               if "=" in line and not line.lstrip().startswith("#")))
    return {**config, **os.environ}


class APIError(RuntimeError):
    def __init__(self, status, body):
        self.status, self.body = status, body
        super().__init__(f"HTTP {status}: {body}")


class Client:
    def __init__(self, user="alice", space=None, admin=False):
        conf = settings()
        self.origin = conf.get("NIMBUS_URL", f'http://127.0.0.1:{conf.get("NIMBUS_PORT", "8183")}')
        self.headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if token := conf.get(f"NIMBUS_{user.upper()}"):
            self.headers["Authorization"] = f"Bearer {token}"
        if space:
            self.headers["X-Nimbus-Space"] = space
        if space or admin:
            self.headers["X-Nimbus-Fixture"] = conf.get("NIMBUS_FIXTURE", "")

    def open(self, method, path, payload=None):
        data = json.dumps(payload, ensure_ascii=False).encode() if payload is not None else None
        try:
            return urlopen(Request(self.origin + path, data, self.headers, method=method), timeout=76)
        except HTTPError as err:
            with err:
                raise APIError(err.code, json.loads(err.read())) from None

    def json(self, method, path, payload=None):
        with self.open(method, path, payload) as response:
            return json.load(response)

    def message(self, dialog, text, key=None, on_event=None):
        answer = []
        output = {"status": "incomplete_stream", "ttft_ms": None}
        start = time.monotonic()
        with self.open("POST", f"/dialogs/{dialog}/messages",
                       {"text": text, "idempotency_key": key or uuid4().hex}) as response:
            event = ""
            for raw in response:
                line = raw.decode().strip()
                if line.startswith("event: "):
                    event = line[7:]
                elif line.startswith("data: "):
                    payload = json.loads(line[6:])
                    if event == "text":
                        answer.append(payload["text"])
                        if output["ttft_ms"] is None and payload["text"].strip():
                            output["ttft_ms"] = round((time.monotonic() - start) * 1000, 2)
                    elif event in {"meta", "done", "error"}:
                        output.update(payload)
                        if event != "meta":
                            output["status"] = event
                    if on_event and on_event(event, payload) is False:
                        output["status"] = "client_disconnected"
                        break
        return dict(output, answer="".join(answer), elapsed_ms=round((time.monotonic() - start) * 1000, 2))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--user", default="alice")
    actions = parser.add_subparsers(dest="command", required=True)
    actions.add_parser("health")
    for label, arguments in {
        "ask": ("dialog", "text"), "confirm": ("dialog", "proposal"), "history": ("dialog",),
        "remember": ("key", "value"), "forget": ("key",), "trace": ("request",)
    }.items():
        command = actions.add_parser(label)
        for arg in arguments:
            command.add_argument(arg)
        if label in {"ask", "confirm"}:
            command.add_argument("--key")
    actions.add_parser("reindex")
    args = parser.parse_args()
    client = Client(args.user)
    match args.command:
        case "health":
            result = {"stack": client.json("GET", "/health"), "llm": client.json("GET", "/health/llm")}
        case "ask":
            def display(event, payload):
                if event == "text":
                    print(payload["text"], end="", flush=True)
            result = client.message(args.dialog, args.text, args.key, display)
            print()
            result.pop("answer")
        case "confirm":
            result = client.json("POST", f"/dialogs/{args.dialog}/confirm",
                                 {"proposal_id": args.proposal, "idempotency_key": args.key or args.proposal})
        case "history":
            result = client.json("GET", f"/dialogs/{args.dialog}/history")
        case "remember":
            result = client.json("PUT", f"/memory/{args.key}", {"value": args.value})
        case "forget":
            result = client.json("DELETE", f"/memory/{args.key}")
        case "reindex":
            result = client.json("POST", "/memory/reindex")
        case "trace":
            result = client.json("GET", f"/traces/{args.request}")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (APIError, OSError) as error:
        raise SystemExit(str(error))
