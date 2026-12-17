#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
command -v ollama >/dev/null || { echo 'Install Ollama first: https://ollama.com/download' >&2; exit 1; }
export OLLAMA_HOST="${OLLAMA_HOST:-127.0.0.1:11435}"
export OLLAMA_MODELS="$PWD/.local/ollama"
export OLLAMA_NUM_PARALLEL="${OLLAMA_NUM_PARALLEL:-4}"
export OLLAMA_MAX_LOADED_MODELS=2
mkdir -p "$OLLAMA_MODELS"
case "${1:-}" in
  serve) exec ollama serve ;;
  pull)
    if ! ollama list >/dev/null 2>&1; then
      ollama serve >.local/ollama.log 2>&1 &
      pid=$!
      trap 'kill "$pid" 2>/dev/null || true' EXIT
      trap 'exit 130' INT TERM
      for delay in 1 2 3 4 5; do
        ollama list >/dev/null 2>&1 && break
        sleep 1
      done
    fi
    for model in qwen3:8b-q4_K_M bge-m3:567m-fp16; do
      ollama show "$model" >/dev/null 2>&1 || ollama pull "$model"
    done
    ollama list
    ;;
  *) exit 2 ;;
esac
