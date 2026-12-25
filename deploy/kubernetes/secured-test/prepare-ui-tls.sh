#!/bin/bash
# Creates the Secret kafka3o-ui-tls (tls.crt, tls.key, ca.crt) for the UI server's TLS listener on the pod IP.
# Run it on the node, like configure-cognito.sh. Usage: prepare-ui-tls.sh
#
# - A dedicated UI CA (ECDSA P-256) is created once in $KAFKA3O_UI_CA_DIR (default ~/kafka3o-ui-ca, mode 0700) and
#   reused for later certificates. Its key never goes into the cluster; only its certificate does, as ca.crt.
# - The server certificate (ECDSA P-256, serverAuth only, 365 days) names the Service kafka3o-ui and the public
#   host names in the ConfigMap kafka3o-front-public (key origins).
# - An existing Secret is never changed. To renew, delete it, run this script again and restart the deployment.
# - The reverse proxy must connect with HTTPS, verify the certificate against the printed CA certificate, and
#   verify the public host name (for example nginx: proxy_ssl_verify on; proxy_ssl_name $host).
set -euo pipefail
namespace="kafka3o-test-clusters"
secret_name="kafka3o-ui-tls"
service_name="kafka3o-ui"
ca_dir="${KAFKA3O_UI_CA_DIR:-$HOME/kafka3o-ui-ca}"
if [ "$#" -ne 0 ]; then sed -n 3p "$0" | sed 's/^# //'; exit 2; fi
umask 077
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
# Runs openssl quietly, but shows its messages when it fails.
ssl() { openssl "$@" 2>"$work/openssl.err" || { cat "$work/openssl.err" >&2; exit 1; }; }

if kubectl -n "$namespace" get secret "$secret_name" -o name >/dev/null 2>&1; then
  echo "Secret $secret_name already exists; nothing changed. UI CA certificate: $ca_dir/ca.crt"
  exit 0
fi

names=("$service_name" "$service_name.$namespace" "$service_name.$namespace.svc" "$service_name.$namespace.svc.cluster.local")
origins="$(kubectl -n "$namespace" get configmap kafka3o-front-public -o 'jsonpath={.data.origins}' 2>/dev/null || true)"
IFS=',' read -r -a entries <<< "$origins"
for entry in "${entries[@]}"; do
  entry="${entry// /}"
  [ -n "$entry" ] || continue
  [[ "$entry" =~ ^https://([A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*)(:[0-9]{1,5})?$ ]] \
    || { echo "kafka3o-front-public has an entry that is not https://<host>[:port]; nothing changed" >&2; exit 1; }
  names+=("${BASH_REMATCH[1],,}")
done

mkdir -p -m 0700 "$ca_dir"
if [ ! -e "$ca_dir/ca.key" ] && [ ! -e "$ca_dir/ca.crt" ]; then
  # Made in the private work directory and moved in only when both files exist.
  ssl ecparam -name prime256v1 -genkey -noout -out "$work/ca.key"
  ssl req -x509 -new -key "$work/ca.key" -sha256 -days 1095 -subj "/CN=Kafka3O UI CA" \
    -addext "basicConstraints=critical,CA:TRUE,pathlen:0" -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -out "$work/ca.crt"
  mv "$work/ca.key" "$ca_dir/ca.key"
  mv "$work/ca.crt" "$ca_dir/ca.crt"
elif [ ! -f "$ca_dir/ca.key" ] || [ ! -f "$ca_dir/ca.crt" ]; then
  echo "$ca_dir holds only part of a CA; move it away and run again. Nothing changed." >&2
  exit 1
fi
chmod 0700 "$ca_dir"
chmod 0600 "$ca_dir/ca.key"

san="$(printf 'DNS:%s,' "${names[@]}")"
printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth\nkeyUsage=critical,digitalSignature\nbasicConstraints=critical,CA:FALSE\n' \
  "${san%,}" > "$work/extensions"
ssl ecparam -name prime256v1 -genkey -noout -out "$work/tls.key"
ssl req -new -key "$work/tls.key" -subj "/CN=$service_name" -out "$work/request.csr"
ssl x509 -req -in "$work/request.csr" -CA "$ca_dir/ca.crt" -CAkey "$ca_dir/ca.key" -CAcreateserial \
  -CAserial "$ca_dir/ca.srl" -sha256 -days 365 -extfile "$work/extensions" -out "$work/tls.crt"
ssl verify -CAfile "$ca_dir/ca.crt" -purpose sslserver "$work/tls.crt" >/dev/null
cp "$ca_dir/ca.crt" "$work/ca.crt"

# create, not apply: if another run created the Secret meanwhile, this fails instead of replacing it.
kubectl -n "$namespace" create secret generic "$secret_name" --type=kubernetes.io/tls \
  --from-file=tls.crt="$work/tls.crt" --from-file=tls.key="$work/tls.key" --from-file=ca.crt="$work/ca.crt" >/dev/null
echo "Secret $secret_name created for: ${names[*]}"
echo "UI CA certificate for the reverse proxy: $ca_dir/ca.crt"
