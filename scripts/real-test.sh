#!/bin/bash
# Live test against the real LLM gateway (v4 endpoint). Export LLM_API_KEY first.
# e.g. base https://api-gray.xueersi.com/ai-multimodal-gateway/v4/ai model tal-coding/deepseek-v4.1-flash
set -u
B=http://127.0.0.1:8080
KEY="${LLM_API_KEY:?set LLM_API_KEY}"
BASE="${LLM_BASE_URL:-https://api-gray.xueersi.com/ai-multimodal-gateway/v4/ai}"
MODEL="${LLM_MODEL:-tal-coding/deepseek-v4.1-flash}"

pkill -x easy-agent; pkill -x workspace-res; pkill -x firecracker; sleep 0.5
rm -rf /work/emb-real
nohup /work/bin/easy-agent -addr :8080 -data /work/emb-real -nats-port 4222 \
  -llm-base "$BASE" -llm-key "$KEY" -model "$MODEL" > /work/ea-real.log 2>&1 &
sleep 2.5
nohup /work/bin/workspace-res -addr :8090 -nats nats://127.0.0.1:4222 -files-url http://127.0.0.1:8080 \
  -root /work/ws-new -kernel /work/ws/kernel -initrd /work/ws/initrd.gz > /work/workspace-res.log 2>&1 &
sleep 2

curl -sS -X POST $B/v1/agents -H "content-type: application/json" -d '{"id":"real1","online":true,"system_prompt":"You are a concise assistant. Use the workspace resource when asked to run commands. Always finish with report."}' >/dev/null
curl -sS -X POST $B/v1/grants -H "content-type: application/json" -d '{"agent_id":"real1","resource_type":"workspace","resource_id":"ws-real","method":"*","scope":"workspace:write"}' >/dev/null
curl -sS -X POST $B/v1/agents/real1/send -H "content-type: application/json" \
  -d '{"text":"Run `echo hello-from-real-llm > real.txt && cat real.txt` in workspace ws-real using the resource tool, then report what it printed."}'
echo
sleep "${WAIT:-30}"
echo "--- activity:"; curl -sS $B/v1/agents/real1 | python3 -c 'import json,sys;d=json.load(sys.stdin);print(d["Activity"])'
echo "--- invocations:"; curl -sS $B/v1/agents/real1/invocations | python3 -c 'import json,sys;d=json.load(sys.stdin);[print(i["method"],i["status"],str(i.get("result"))[:140]) for i in d]'
echo "--- reports:"; curl -sS $B/v1/agents/real1/reports | python3 -c 'import json,sys;d=json.load(sys.stdin);[print(r.get("content","")[:400]) for r in d]'
echo "--- messages:"; curl -sS $B/v1/agents/real1/messages | python3 -c 'import json,sys;d=json.load(sys.stdin);[print(m["seq"],m["role"],str(m["content"])[:120]) for m in d]'
tail -8 /work/ea-real.log
