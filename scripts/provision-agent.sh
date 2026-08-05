#!/usr/bin/env bash
set -euo pipefail
AGENT="${1:?usage: provision-agent.sh <agent-id>}"
: "${EMQX_ADMIN_URL:?set EMQX_ADMIN_URL}"
: "${EMQX_ADMIN_TOKEN:?set EMQX_ADMIN_TOKEN}"
PW="$(openssl rand -base64 24)"
H=(-H "Authorization: Bearer ${EMQX_ADMIN_TOKEN}" -H "Content-Type: application/json")

# bootstrap_source: idempotently ensure a built_in_database authn/authz
# source exists. A fresh EMQX has neither configured yet (POST creates it);
# a previously-provisioned broker already has it. We tolerate ONLY "created"
# (200/201/204) and "already exists" responses; any other status -- a real
# network error, auth failure (401/403), a genuine bad request (400 that
# isn't the duplicate case), or server error (5xx) -- is surfaced and aborts
# the script, instead of the old `|| true` which silently swallowed every
# failure.
#
# "Already exists" is verified (against a live emqx/emqx:5.8 container) to
# have TWO different shapes depending on the endpoint:
#   - POST /api/v5/authentication (duplicate authn source)      -> 409
#   - POST /api/v5/authorization/sources (duplicate authz source) -> 400
#     with body {"code":"BAD_REQUEST","message":"{duplicated_authz_source_type,...}"}
# So a plain "only tolerate 409" check would wrongly abort on a
# re-provisioned broker's authz bootstrap. We tolerate 400 ONLY when the
# body's `code` is BAD_REQUEST and `message` mentions "duplicated"; any other
# 400 is a genuine error and still aborts.
bootstrap_source() {
  local label="$1" url="$2" data="$3" body status
  # Capture response body (stdout) and HTTP status separately -- don't
  # merge in curl's own stderr diagnostics (e.g. from --fail-with-body),
  # which would otherwise pollute the body text we pattern-match below.
  body="$(curl -sS -o - -w $'\n%{http_code}' \
    -X POST "$url" "${H[@]}" -d "$data")"
  status="$(printf '%s' "$body" | tail -n1)"
  body="$(printf '%s' "$body" | sed '$d')"
  case "$status" in
    200|201|204|409) : ;;  # created, or already exists (authn shape) -> fine
    400)
      if printf '%s' "$body" | grep -q 'duplicated'; then
        : # already exists (authz shape: 400 BAD_REQUEST/duplicated_*) -> fine
      else
        echo "provision-agent: bootstrap of ${label} failed (HTTP ${status}):" >&2
        printf '%s\n' "$body" >&2
        exit 1
      fi
      ;;
    *)
      echo "provision-agent: bootstrap of ${label} failed (HTTP ${status:-<none>}):" >&2
      printf '%s\n' "$body" >&2
      exit 1
      ;;
  esac
}

# 0) ensure the built_in_database authn/authz sources exist.
bootstrap_source "authn source" \
  "${EMQX_ADMIN_URL}/api/v5/authentication" \
  '{"backend":"built_in_database","mechanism":"password_based","password_hash_algorithm":{"name":"sha256","salt_position":"suffix"},"user_id_type":"username"}'
bootstrap_source "authz source" \
  "${EMQX_ADMIN_URL}/api/v5/authorization/sources" \
  '{"type":"built_in_database","enable":true}'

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
    {\"topic\":\"agentbus/dm/+/inbox\",\"permission\":\"allow\",\"action\":\"publish\"},
    {\"topic\":\"agentbus/convo/+/inbox\",\"permission\":\"allow\",\"action\":\"all\"},
    {\"topic\":\"agentbus/convo/+/presence\",\"permission\":\"allow\",\"action\":\"all\"},
    {\"topic\":\"agentbus/convo/+/ctl\",\"permission\":\"allow\",\"action\":\"all\"}
  ]}]" >/dev/null

echo "agent=${AGENT}"
echo "password=${PW}"
echo "store it on the host: security add-generic-password -s agentbus-${AGENT} -a \"\$USER\" -w '${PW}'  (macOS)"
