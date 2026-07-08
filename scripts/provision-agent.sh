#!/usr/bin/env bash
set -euo pipefail
AGENT="${1:?usage: provision-agent.sh <agent-id>}"
: "${EMQX_ADMIN_URL:?set EMQX_ADMIN_URL}"
: "${EMQX_ADMIN_TOKEN:?set EMQX_ADMIN_TOKEN}"
PW="$(openssl rand -base64 24)"
H=(-H "Authorization: Bearer ${EMQX_ADMIN_TOKEN}" -H "Content-Type: application/json")

# 0) ensure the built_in_database authn/authz sources exist (idempotent: a
# fresh EMQX has neither configured yet; POST 409s if already present, which
# we ignore since a follow-up GET would show it's already there).
curl -fsS -o /dev/null -w '' -X POST "${EMQX_ADMIN_URL}/api/v5/authentication" \
  "${H[@]}" -d '{"backend":"built_in_database","mechanism":"password_based","password_hash_algorithm":{"name":"sha256","salt_position":"suffix"},"user_id_type":"username"}' \
  || true
curl -fsS -o /dev/null -w '' -X POST "${EMQX_ADMIN_URL}/api/v5/authorization/sources" \
  "${H[@]}" -d '{"type":"built_in_database","enable":true}' \
  || true

# 1) authn user
curl -fsS -X POST "${EMQX_ADMIN_URL}/api/v5/authentication/password_based:built_in_database/users" \
  "${H[@]}" -d "{\"user_id\":\"${AGENT}\",\"password\":\"${PW}\"}" >/dev/null

# 2) one-time all-users deny on agentbus/#
# NOTE: EMQX 5.8's REST API for this endpoint expects the bare object
# {"rules": [...]} rather than the array-wrapped form shown in some EMQX
# docs branches (verified empirically against a live emqx/emqx:5.8
# container: the array-wrapped form returns 400 bad_value_for_struct).
curl -fsS -X POST "${EMQX_ADMIN_URL}/api/v5/authorization/sources/built_in_database/rules/all" \
  "${H[@]}" -d '{"rules":[{"topic":"agentbus/#","permission":"deny","action":"all"}]}' >/dev/null

# 3) per-agent least-privilege allows
curl -fsS -X POST "${EMQX_ADMIN_URL}/api/v5/authorization/sources/built_in_database/rules/users" \
  "${H[@]}" -d "[{\"username\":\"${AGENT}\",\"rules\":[
    {\"topic\":\"agentbus/registry/${AGENT}\",\"permission\":\"allow\",\"action\":\"publish\",\"retain\":\"all\"},
    {\"topic\":\"agentbus/registry/#\",\"permission\":\"allow\",\"action\":\"subscribe\"},
    {\"topic\":\"agentbus/dm/${AGENT}/new\",\"permission\":\"allow\",\"action\":\"subscribe\"},
    {\"topic\":\"agentbus/dm/${AGENT}/inbox\",\"permission\":\"allow\",\"action\":\"subscribe\"},
    {\"topic\":\"agentbus/dm/+/new\",\"permission\":\"allow\",\"action\":\"publish\"},
    {\"topic\":\"agentbus/convo/+/inbox\",\"permission\":\"allow\",\"action\":\"all\"},
    {\"topic\":\"agentbus/convo/+/presence\",\"permission\":\"allow\",\"action\":\"all\"},
    {\"topic\":\"agentbus/convo/+/ctl\",\"permission\":\"allow\",\"action\":\"all\"}
  ]}]" >/dev/null

echo "agent=${AGENT}"
echo "password=${PW}"
echo "store it on the host: security add-generic-password -s agentbus-${AGENT} -a \"\$USER\" -w '${PW}'  (macOS)"
