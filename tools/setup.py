import json
import os
import signal
import subprocess
import sys
from contextlib import suppress
from pathlib import Path
from secrets import token_urlsafe
from shutil import which
from time import monotonic, sleep
from urllib.parse import urlsplit
from urllib.request import urlopen

LOCAL = Path(".local")
MODEL = LOCAL / "ollama-process.json"
LOG = LOCAL / "ollama.log"


def init_tokens():
    LOCAL.mkdir(exist_ok=True)
    path = LOCAL / "tokens.env"
    with suppress(FileExistsError), path.open("x") as stream:
        path.chmod(0o600)
        for name in ("ALICE", "ANTON", "OLGA", "BORIS", "FIXTURE", "INTERNAL"):
            stream.write(f"NIMBUS_{name}={token_urlsafe(32)}\n")


def compose(*args, capture=False):
    return subprocess.run(("docker", "compose", *args), check=True, text=True,
                          stdout=subprocess.PIPE if capture else None).stdout


def listening(address):
    try:
        with urlopen(f"http://{address}/api/tags", timeout=1) as response:
            return isinstance(json.load(response).get("models"), list)
    except (OSError, ValueError):
        return False


def process_identity(pid):
    info = subprocess.run(("ps", "-p", str(pid), "-o", "lstart=", "-o", "comm="),
                          capture_output=True, text=True)
    return info.stdout.strip() if info.returncode == 0 else None


def provision_ollama(address):
    if not which("ollama"):
        raise SystemExit("Ollama must be installed: https://ollama.com/download")
    env = {**os.environ, "OLLAMA_HOST": address}
    if not listening(address):
        with LOG.open("ab") as output:
            process = subprocess.Popen(("sh", "tools/models.sh", "serve"), env=env, start_new_session=True,
                                       stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT)
        deadline = monotonic() + 20
        while process.poll() is None and monotonic() < deadline:
            if listening(address):
                MODEL.write_text(json.dumps({"pid": process.pid, "identity": process_identity(process.pid)}))
                break
            sleep(0.25)
        else:
            if process.poll() is None:
                process.terminate()
            raise SystemExit(f"Ollama did not start at {address}. See {LOG}.")
    subprocess.run(("sh", "tools/models.sh", "pull"), env=env, check=True)


def stop_ollama():
    if MODEL.is_file():
        record = json.loads(MODEL.read_text())
        if record["identity"] and process_identity(record["pid"]) == record["identity"]:
            with suppress(ProcessLookupError):
                os.kill(record["pid"], signal.SIGTERM)
        MODEL.unlink()


def up():
    init_tokens()
    services = json.loads(compose("config", "--format", "json", capture=True))["services"]
    config = services["app"]["environment"]
    compose("up", "--build", "--wait")
    if config["PROVIDER"] == "ollama":
        url = urlsplit(config["OLLAMA_URL"])
        if url.scheme == "http" and url.hostname == "host.docker.internal":
            address = "127.0.0.1"
            if sys.platform == "linux":
                address = compose("exec", "-T", "app", "python", "-c",
                                  "import socket; print(socket.gethostbyname('host.docker.internal'))",
                                  capture=True).strip()
            provision_ollama(f"{address}:{url.port or 80}")
        status = json.loads(compose("exec", "-T", "-e", "NIMBUS_URL=http://127.0.0.1:8000",
                                    "app", "python", "-m", "nimbus.cli", "health", capture=True))["llm"]
        if status["status"] != "ok":
            raise SystemExit(f"Ollama at {config['OLLAMA_URL']} is not ready: {status}. Run make health.")


def main(action):
    if action == "up":
        up()
    elif action in {"down", "clean"}:
        compose("down", *(("--volumes",) if action == "clean" else ()))
        stop_ollama()
    else:
        raise SystemExit("Usage: tools/setup.py up|down|clean")


if __name__ == "__main__":
    try:
        main(sys.argv[1] if len(sys.argv) == 2 else "")
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode) from None
