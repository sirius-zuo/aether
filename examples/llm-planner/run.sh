#!/usr/bin/env bash
# Launch six AgentVerse A2A services, then submit through the Aether registry
# and durable orchestrator. The Aether registry must already be running.
set -euo pipefail

MODEL_BASE_URL="${MODEL_BASE_URL:-http://localhost:9090/v1}"
MODEL_API_KEY="${MODEL_API_KEY:-}"
MODEL_NAME="${MODEL_NAME:-Qwen3.6-35B-A3B-GGUF}"
export MODEL_BASE_URL MODEL_API_KEY MODEL_NAME

pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null || true; }
trap cleanup EXIT

roles=(plan gather_context analyze_pros analyze_cons assess_cost synthesize)
ports=(9101 9102 9103 9104 9105 9106)

for i in "${!roles[@]}"; do
  role="${roles[$i]}"
  ROLE="$role" PORT="${ports[$i]}" \
    cargo run -q -p example-llm-planner --bin llm-planner-agent &
  pids+=($!)
done

# Wait for every Agent Card to answer.
for port in "${ports[@]}"; do
  for _ in $(seq 1 50); do
    curl -sf "http://127.0.0.1:${port}/.well-known/agent-card.json" >/dev/null && break
    sleep 0.2
  done
  curl -sf "http://127.0.0.1:${port}/.well-known/agent-card.json" >/dev/null || {
    echo "AgentVerse service on port ${port} did not start" >&2
    exit 1
  }
done

cargo run -q -p example-llm-planner --bin llm-planner -- "${1:-Should we migrate from REST to gRPC?}"
