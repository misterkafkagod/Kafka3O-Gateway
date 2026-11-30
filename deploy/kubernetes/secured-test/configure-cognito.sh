#!/bin/bash
# Creates or updates the Console's Cognito Secret (kafka3o-console-cognito) for the EKS-D test deployment.
# Usage: configure-cognito.sh <region> <user-pool-id> <app-client-id> <managed-login-domain-url>
#   e.g. configure-cognito.sh sa-east-1 sa-east-1_AbCd12345 1a2b3c4d5e6f7g8h9i0j https://my-prefix.auth.sa-east-1.amazoncognito.com
# The app-client secret is read from the terminal without echo. The attempt and refresh-token keys are kept when
# the Secret already has them (changing them signs Cognito users out); otherwise two independent 32-byte keys are
# generated. Nothing secret is printed; the temporary file is private and removed.
set -euo pipefail
namespace="kafka3o-test-clusters"
secret_name="kafka3o-console-cognito"
if [ "$#" -ne 4 ]; then sed -n 3,4p "$0" | sed 's/^# //'; exit 2; fi
region="$1" pool="$2" client="$3" domain="${4%/}"
[[ "$region" =~ ^[a-z]{2}(-[a-z]+)+-[0-9]$ ]] || { echo "unexpected region: $region" >&2; exit 2; }
[[ "$pool" =~ ^${region}_[A-Za-z0-9]+$ ]] || { echo "the user pool ID must look like ${region}_XXXXXXXXX" >&2; exit 2; }
[[ "$client" =~ ^[A-Za-z0-9_-]{1,128}$ ]] || { echo "unexpected app client ID" >&2; exit 2; }
[[ "$domain" =~ ^https://[A-Za-z0-9.-]+$ ]] || { echo "the managed-login domain must be https://<host> with no path" >&2; exit 2; }

read -rsp "App client secret (not shown): " client_secret || [ -n "$client_secret" ]; echo
[ -n "$client_secret" ] || { echo "no secret entered; nothing changed" >&2; exit 1; }

existing() { kubectl -n "$namespace" get secret "$secret_name" -o "jsonpath={.data.$1}" 2>/dev/null | base64 -d 2>/dev/null || true; }
new_key() { head -c 32 /dev/urandom | base64 | tr '+/' '-_' | tr -d '=\n'; }
attempt_key="$(existing KAFKA3O_CONSOLE_COGNITO_ATTEMPT_KEY)"; attempt_key="${attempt_key:-$(new_key)}"
refresh_key="$(existing KAFKA3O_CONSOLE_COGNITO_REFRESH_TOKEN_KEY)"; refresh_key="${refresh_key:-$(new_key)}"
[ "$attempt_key" != "$refresh_key" ] || refresh_key="$(new_key)"

issuer="https://cognito-idp.${region}.amazonaws.com/${pool}"
umask 077
env_file="$(mktemp)"
trap 'rm -f -- "$env_file"' EXIT
cat > "$env_file" <<SETTINGS
KAFKA3O_CONSOLE_COGNITO_ISSUER=$issuer
KAFKA3O_CONSOLE_COGNITO_JWKS_URL=$issuer/.well-known/jwks.json
KAFKA3O_CONSOLE_COGNITO_CLIENT_ID=$client
KAFKA3O_CONSOLE_COGNITO_AUTHORIZATION_URL=$domain/oauth2/authorize
KAFKA3O_CONSOLE_COGNITO_TOKEN_URL=$domain/oauth2/token
KAFKA3O_CONSOLE_COGNITO_LOGOUT_URL=$domain/logout
KAFKA3O_CONSOLE_COGNITO_CLIENT_AUTHENTICATION=basic
KAFKA3O_CONSOLE_COGNITO_CLIENT_SECRET=$client_secret
KAFKA3O_CONSOLE_COGNITO_ATTEMPT_KEY=$attempt_key
KAFKA3O_CONSOLE_COGNITO_REFRESH_TOKEN_KEY=$refresh_key
SETTINGS
kubectl -n "$namespace" create secret generic "$secret_name" --from-env-file="$env_file" --dry-run=client -o yaml \
  | kubectl apply -f - >/dev/null
echo "Secret $secret_name updated. Apply it with: kubectl -n $namespace rollout restart deploy/kafka3o-manual"
