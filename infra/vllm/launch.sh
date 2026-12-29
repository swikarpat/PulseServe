#!/usr/bin/env bash
set -euo pipefail

# Pinned vLLM launch configuration for egress-blocked GPU inference pod.
# Adjust MODEL_PATH and MAX_MODEL_LEN for your target GPU VRAM.
MODEL_PATH="${VLLM_MODEL_PATH:-Qwen/Qwen2.5-3B-Instruct-AWQ}"
PORT="${VLLM_PORT:-8001}"
GPU_MEM_UTIL="${VLLM_GPU_MEMORY_UTILIZATION:-0.88}"
MAX_MODEL_LEN="${VLLM_MAX_MODEL_LEN:-4096}"
MAX_NUM_SEQS="${VLLM_MAX_NUM_SEQS:-64}"
DTYPE="${VLLM_DTYPE:-half}"

exec python3 -m vllm.entrypoints.openai.api_server \
  --model "${MODEL_PATH}" \
  --host 0.0.0.0 \
  --port "${PORT}" \
  --dtype "${DTYPE}" \
  --gpu-memory-utilization "${GPU_MEM_UTIL}" \
  --max-model-len "${MAX_MODEL_LEN}" \
  --max-num-seqs "${MAX_NUM_SEQS}" \
  --enable-prefix-caching \
  --disable-log-requests
