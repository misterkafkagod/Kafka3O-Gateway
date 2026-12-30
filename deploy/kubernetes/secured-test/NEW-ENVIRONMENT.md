# Setting up Kafka3O in another environment

This file lists everything you need to set up when you deploy the secured Kafka3O stack (Console, Gateways and UI)
to a Kubernetes cluster other than the `eksd-01` test cluster. The files it refers to sit next to it in
`deploy/kubernetes/secured-test/`; `README.md` there describes the existing test deployment.

No real secret, password, pool ID or client ID belongs in this file or in git. Every secret goes into a Kubernetes
Secret, and nothing below prints one.

## 1. What gets deployed

One pod (Deployment `kafka3o-manual`, `replicas: 1`, `strategy: Recreate`) with these containers:

| Container | Listens on | Role |
|---|---|---|
| `front` | `:5173` HTTP (pod IP and loopback; Service `kafka3o-ui`, NodePort 30573) | Serves the UI and relays `/api` to the Console |
| `console` | `127.0.0.1:8443` HTTPS, `127.0.0.1:9443` mTLS | Sign-in, roles, cluster classification, emergency mode, audit; SQLite on a persistent volume |
| one `gateway-*` per Kafka cluster | `127.0.0.1:8081`, `8082`, … HTTPS | Talks to one Kafka cluster; accepts only the Console |

The init containers do three things:
- `prepare-ui` unpacks the UI.
- `prepare-service-pki` creates a new internal CA and one certificate per service at every pod start. Nothing to set up.
- `bootstrap-console` creates the first administrator once.

### Limits of this layout

- **Host names must be listed.** The front always accepts `http://localhost:5173` (port-forward) and, in addition,
  the HTTPS origins in the optional ConfigMap `kafka3o-front-public` (key `origins`, comma-separated); any other
  Host is refused. TLS ends at the reverse proxy, which must keep the Host header. From M26 P138 the UI server
  serves the NodePort over HTTPS only: the proxy must connect with HTTPS and verify the certificate and the host
  name against the UI CA certificate from `prepare-ui-tls.sh` (README, "TLS from the reverse proxy to the pod").
  Cognito returns to the single `KAFKA3O_CONSOLE_PUBLIC_ORIGIN`, so Cognito sign-in works on one origin at a time.
- **`deploy.sh` targets `eksd-01`.** It copies the binaries over SSH to a hostPath on the node, and the namespace is
  fixed in the scripts. Section 4 lists what to change.

## 2. Prerequisites

- [ ] A Kubernetes cluster and a namespace for Kafka3O, plus `kubectl` access to it.
- [ ] A node to pin the pod to, because the Console's SQLite volume is a local PersistentVolume.
- [ ] SSH with `sudo` to that node, if you use `deploy.sh` as is.
- [ ] Build tools: Go (build with `CGO_ENABLED=0 GOOS=linux GOARCH=amd64`), Node.js with `npm`, and the UI checkout
  `Kafka3O-UI` next to `Kafka3O-Gateway`.
- [ ] Each Kafka cluster reachable from the pod with TLS and SASL SCRAM-SHA-512. You need its broker address, its CA
  certificate and a SCRAM user.
- [ ] Optional: an AWS Cognito User Pool for single sign-on (section 7).

## 3. Values to choose

Fill these in before editing anything:

| Value | eksd-01 test value | Yours |
|---|---|---|
| Namespace | `kafka3o-test-clusters` | |
| Node name (`kubernetes.io/hostname`) | `eksd-01` | |
| Console data path on the node | `/var/lib/kafka3o-console` | |
| Binary directory on the node | `/var/lib/kafka3o-secured-<hash>` (set by `deploy.sh`) | |
| Cluster ID and display name, per Kafka cluster | `kafka-a` / "Kafka A", `kafka-b` / "Kafka B" | |
| Gateway port per cluster | `8081`, `8082` | |
| Broker bootstrap address per cluster | `kafka-a.kafka3o-test-clusters.svc.cluster.local:9092` | |
| SCRAM user per cluster | `kafka3otest-a`, `kafka3otest-b` | |
| Kafka Secret per cluster (keys `tls.crt`, `sasl.password`) | `kafka-a-security`, `kafka-b-security` | |
| First administrator's username | `admin` | |

Cluster IDs are lowercase and stable. They appear in URLs, roles, the audit log and the service certificates.

## 4. Files to adapt

### `clusters.json`

The Console's list of clusters. Add one entry per Gateway:

```json
{
  "clusters": [
    { "id": "<cluster-id>", "name": "<Display name>", "gatewayUrl": "https://127.0.0.1:<gateway-port>" }
  ]
}
```

### `prepare-service-pki.sh`

Add one `issue` line per Gateway, and remove the lines for Gateways you don't have. The identity must be
`spiffe://kafka3o/gateway/<cluster-id>`:

```bash
issue "$root"/run/pki-gateway-<x> "spiffe://kafka3o/gateway/<cluster-id>"
```

### `storage.yaml`

Change these fields:
- `claimRef.namespace` and the PVC's `metadata.namespace`: your namespace.
- `local.path`: the Console data path.
- The node name in `nodeAffinity`.

The volume root must be owned by uid and gid 1000 with mode `2770`, and the database files must have mode `0600`.
`deploy.sh` sets this over SSH.

### `deployment.yaml`

- `metadata.namespace`: your namespace.
- `nodeSelector`: your node.
- **One `gateway-*` container per cluster.** Copy `gateway-b` and change:
  - `KAFKA3O_HTTP__LISTEN`: `127.0.0.1:<gateway-port>`;
  - `KAFKA3O_KAFKA__BROKERS`;
  - `KAFKA3O_KAFKA__SASL__USERNAME`;
  - the `KAFKA3O_KAFKA_SASL_PASSWORD` secretKeyRef;
  - `KAFKA3O_SECURITY__CLUSTERID`: the cluster ID;
  - its `pki-gateway-<x>` and `kafka-<x>-ca` volume mounts.
- **Volumes:** add `pki-gateway-<x>` (an in-memory emptyDir) and `kafka-<x>-ca` (from the Kafka Secret's `tls.crt`).
  Mount `pki-gateway-<x>` in the `prepare-service-pki` init container as well.
- **Remove the optional features you don't use** from `gateway-a`. Each is independent:
  - Kafka Connect: `KAFKA3O_CONNECT__URL`.
  - Backups: `KAFKA3O_BACKUP__*`, `KAFKA3O_BACKUP_S3_*`.
  - Prometheus metrics: `KAFKA3O_METRICS__LISTEN`, `KAFKA3O_METRICS_TOKEN`.

### `deploy.sh`, `configure-cognito.sh` and `rollback.sh`

- Replace `kafka3o-test-clusters` with your namespace.
- Pass your node's SSH address as the first argument to `deploy.sh`.
- `deploy.sh` uses `kubectl replace`, which only works when a `kafka3o-manual` Deployment already exists. On a new
  cluster, use `kubectl apply` for the first deployment.
- Its rollback export expects the old shared-token pod, and on a new cluster there is nothing to roll back. The
  export is skipped when the existing deployment is already labeled `kafka3o.dev/mode: secured`.

## 5. Secrets

Create these in your namespace before the first deployment:

| Secret | Keys | Needed? | Contents |
|---|---|---|---|
| `kafka-<x>-security`, one per cluster | `tls.crt`, `sasl.password` | Yes | Kafka CA certificate and the SCRAM password (`test-kafka/create-test-secrets.sh` makes test ones) |
| `kafka3o-console-bootstrap` | `secret`, `input` | First start only | First administrator (section 6); delete it afterwards |
| `kafka3o-metrics-token` | `token` | Only with metrics | Bearer token for `/metrics` (`deploy.sh` creates it if missing) |
| `kafka3o-backup-read` | `access-key`, `secret-key` | Optional | Read-only S3 identity for listing backups |
| `kafka3o-console-cognito` | `KAFKA3O_CONSOLE_COGNITO_*` (section 7) | Optional | Cognito sign-in; without it, only local sign-in is offered |
| `kafka3o-ui-tls` | `tls.crt`, `tls.key`, `ca.crt` | From M26 P138 | The UI server's certificate for the NodePort; made by `prepare-ui-tls.sh` on the node, which keeps the UI CA key in `~/kafka3o-ui-ca` |

`deploy.sh` also creates two ConfigMaps from the files: `kafka3o-secured-config` (from `clusters.json` and
`prepare-service-pki.sh`) and `kafka3o-secured-ui` (the UI as `site.tar.gz`).

## 6. First administrator

The `input` key holds three lines:
1. the bootstrap secret, the same value as the `secret` key, at most 128 bytes;
2. the username, lowercase with no spaces, for example `admin`;
3. the password, at least 6 characters.

Create the Secret without the password reaching your shell history or the screen:

```bash
read -rsp "Bootstrap password: " pw; echo
secret="$(head -c 32 /dev/urandom | base64 | tr '+/' '-_' | tr -d '=\n')"   # 43 characters of unpadded base64url
dir="$(mktemp -d)"; umask 077
printf '%s' "$secret" > "$dir/secret"
printf '%s\n%s\n%s' "$secret" admin "$pw" > "$dir/input"
kubectl -n <namespace> create secret generic kafka3o-console-bootstrap --from-file=secret="$dir/secret" --from-file=input="$dir/input"
rm -rf -- "$dir"; unset pw secret
```

After the pod starts, check that the init container logged `bootstrapped`, then delete the Secret:

```bash
kubectl -n <namespace> logs deploy/kafka3o-manual -c bootstrap-console
kubectl -n <namespace> delete secret kafka3o-console-bootstrap
```

A marker file on the data volume keeps the bootstrap from running again.

## 7. Cognito sign-in (optional)

1. **Set up the User Pool's app client.** It must be a confidential client using the authorization code grant with
   the `openid` scope and managed login. Add:
   - callback URL `http://localhost:5173/auth/cognito/callback`;
   - sign-out URL `http://localhost:5173/`.
2. **Create groups** in the pool, for example `kafka3o-admins` and `kafka3o-viewers`, and add users to them.
3. **Create the Secret** by running `configure-cognito.sh <region> <user-pool-id> <app-client-id> <managed-login-domain-url>`.
   - Type the app-client secret when asked; it is not shown.
   - The script also generates the two encryption keys.
   - It writes these keys to the Secret `kafka3o-console-cognito`:

| Key | Value |
|---|---|
| `KAFKA3O_CONSOLE_COGNITO_ISSUER` | `https://cognito-idp.<region>.amazonaws.com/<user-pool-id>` |
| `KAFKA3O_CONSOLE_COGNITO_JWKS_URL` | `<issuer>/.well-known/jwks.json` |
| `KAFKA3O_CONSOLE_COGNITO_CLIENT_ID` | App client ID |
| `KAFKA3O_CONSOLE_COGNITO_CLIENT_SECRET` | App client secret |
| `KAFKA3O_CONSOLE_COGNITO_CLIENT_AUTHENTICATION` | `basic` (or `public` for a client without a secret) |
| `KAFKA3O_CONSOLE_COGNITO_AUTHORIZATION_URL` | `<domain>/oauth2/authorize` |
| `KAFKA3O_CONSOLE_COGNITO_TOKEN_URL` | `<domain>/oauth2/token` |
| `KAFKA3O_CONSOLE_COGNITO_LOGOUT_URL` | `<domain>/logout` |
| `KAFKA3O_CONSOLE_COGNITO_ATTEMPT_KEY` | 32 random bytes, unpadded base64url |
| `KAFKA3O_CONSOLE_COGNITO_REFRESH_TOKEN_KEY` | 32 random bytes, unpadded base64url, different from the attempt key |
| `KAFKA3O_CONSOLE_COGNITO_CA_FILE` | Optional; only for a private CA in front of Cognito |

   Changing either key signs every Cognito user out.

4. **Restart the pod.** Run `kubectl -n <namespace> rollout restart deploy/kafka3o-manual`. The Console logs
   `Cognito sign-in available` once it has reached Cognito.
5. **Map the groups to roles.** Sign in as a local ADMIN and open Administration. A Cognito user whose groups aren't
   mapped gets no access.

## 8. Deploy and first sign-in

```bash
./deploy/kubernetes/secured-test/deploy.sh <user>@<node-address>
kubectl -n <namespace> port-forward deployment/kafka3o-manual 5173:5173 --address 127.0.0.1
```

Open `http://localhost:5173` and sign in as the first administrator.

Two things can get in the way:
- After each rollout, restart the port-forward.
- If another program on your computer already uses port 5173, `localhost` may reach that program instead. Stop it
  before opening the page.

## 9. After the first sign-in (in the UI, as ADMIN)

1. **Classify every cluster** under Administration as Production or Non-production. Until a cluster is classified, it
   refuses every change.
2. **Production clusters are read-only.** To change one, an ADMIN of that cluster clicks **Enable emergency mode**,
   enters a reason and confirms with their password.
   - Emergency mode lasts 30 minutes, and the reason is recorded in the audit with every change made during it.
   - There is nothing to configure for it.
   - A Cognito administrator confirms by signing in again at Cognito, which always asks for the password (`prompt=login`).
3. **Create local accounts** and give them roles: VIEWER, OPERATOR or ADMIN, for all clusters or for one.
4. **Map Cognito groups** to roles, if you set up Cognito.

## 10. Settings reference

### Console (`console` container)

| Setting | Test value | Notes |
|---|---|---|
| `KAFKA3O_CONSOLE_DB_PATH` | `/var/lib/kafka3o-console/console.sqlite` | Absolute path on the persistent volume |
| `KAFKA3O_CONSOLE_LISTEN` | `127.0.0.1:8443` | Must be a numeric loopback address |
| `KAFKA3O_CONSOLE_ORIGIN` | `https://127.0.0.1:8443` | Exact HTTPS origin of the listener |
| `KAFKA3O_CONSOLE_TLS_CERT_FILE`, `_TLS_KEY_FILE` | `/run/pki-console/tls.crt`, `tls.key` | Created at pod start |
| `KAFKA3O_CONSOLE_CLUSTERS_FILE` | `/etc/kafka3o-secured/clusters.json` | From the ConfigMap |
| `KAFKA3O_CONSOLE_POLICY_LISTEN` | `127.0.0.1:9443` | mTLS listener the Gateways ask for permission |
| `KAFKA3O_CONSOLE_POLICY_TLS_CERT_FILE`, `_POLICY_TLS_KEY_FILE` | Console certificate | |
| `KAFKA3O_CONSOLE_SERVICE_CA_FILE` | `/run/pki-console/ca.crt` | |
| `KAFKA3O_CONSOLE_GATEWAY_CLIENT_CERT_FILE`, `_GATEWAY_CLIENT_KEY_FILE` | Console certificate | Used when the Console calls the Gateways |
| `KAFKA3O_CONSOLE_BACKUP_DIR` | `/var/lib/kafka3o-console/backups` | 7 daily SQLite snapshots |
| `KAFKA3O_CONSOLE_PUBLIC_ORIGIN` | `http://localhost:5173` | Where Cognito sends the browser back. HTTPS, or HTTP only on localhost or a loopback address |
| `KAFKA3O_CONSOLE_BOOTSTRAP_SECRET` | From the bootstrap Secret | Init container only |

### Gateway (one `gateway-*` container per cluster)

| Setting | Notes |
|---|---|
| `KAFKA3O_HTTP__LISTEN` | `127.0.0.1:<gateway-port>`, matching `clusters.json` |
| `KAFKA3O_HTTP__TLS__CERTIFICATEFILE`, `KAFKA3O_HTTP__TLS__KEYFILE` | `/run/pki/tls.crt`, `/run/pki/tls.key` |
| `KAFKA3O_KAFKA__BROKERS` | Broker bootstrap address |
| `KAFKA3O_KAFKA__TLS__ENABLED`, `KAFKA3O_KAFKA__TLS__CAFILE` | `true`, `/run/kafka-ca/ca.crt` |
| `KAFKA3O_KAFKA__SASL__MECHANISM`, `KAFKA3O_KAFKA__SASL__USERNAME` | `SCRAM-SHA-512`, SCRAM user |
| `KAFKA3O_KAFKA_SASL_PASSWORD` | From `kafka-<x>-security`, key `sasl.password` |
| `KAFKA3O_SECURITY__MODE` | `secured` |
| `KAFKA3O_SECURITY__CLUSTERID` | The cluster ID |
| `KAFKA3O_SECURITY__SERVICECAFILE`, `__CLIENTCERTIFICATEFILE`, `__CLIENTKEYFILE` | `/run/pki/ca.crt`, `tls.crt`, `tls.key` |
| `KAFKA3O_SECURITY__POLICYURL` | `https://127.0.0.1:9443` |
| `KAFKA3O_CONNECT__URL` | Optional: Kafka Connect REST URL |
| `KAFKA3O_BACKUP__S3ENDPOINT`, `__BUCKET`, `__REGION`, `__PREFIX` | Optional: S3 backup storage |
| `KAFKA3O_BACKUP_S3_ACCESS_KEY`, `KAFKA3O_BACKUP_S3_SECRET_KEY` | Optional: from `kafka3o-backup-read` |
| `KAFKA3O_METRICS__LISTEN`, `KAFKA3O_METRICS_TOKEN` | Optional: Prometheus listener and its token |
| `KAFKA3O_METRICS__PARTITIONS` | Optional: `false` leaves offsets and lag per partition out of Prometheus (default `true`) |

### UI build

| Setting | Value |
|---|---|
| `VITE_KAFKA3O_CONSOLE_SECURED` | `true` at build time (`deploy.sh` sets it). The secured UI gets the cluster list from the Console, not from `config.json` |
