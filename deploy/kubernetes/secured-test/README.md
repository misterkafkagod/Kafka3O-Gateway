# Secured EKS-D test deployment (M10)

This replaces the shared-token `kafka3o-manual` pod on `eksd-01` with the
secured stack. The Kafka StatefulSets, their volumes and their Secrets are not
changed. Access stays the same: forward port 5173 and open
`http://localhost:5173` (Chromium treats `localhost` as a secure context, so no
certificate needs to be trusted; see the
[cutover discovery](../../../../Kafka3O-UI/spec/discovery/eksd-https-cutover.md)).

Pod layout (all containers run as uid 1000 with a read-only root filesystem):

| Container | Listens on (pod loopback) | Role |
|---|---|---|
| `front` | `5173` (HTTP, forwarded) | Serves the secured UI; relays `/api` to the Console after checking Host/Origin |
| `console` | `8443` HTTPS, `9443` mTLS policy | Sign-in, sessions, grants, classification, delegation, audit; SQLite on PV `kafka3o-console` |
| `gateway-a`, `gateway-b` | `8081`, `8082` HTTPS (secured mode) | Accept only the Console with a current delegation; no shared token |

Init containers unpack the UI, generate a per-pod service CA and one
certificate per identity (`spiffe://kafka3o/console`,
`spiffe://kafka3o/gateway/kafka-a|kafka-b`) into memory volumes, and bootstrap
the first administrator once from the optional `kafka3o-console-bootstrap`
Secret (keys `secret` and `input`; delete it after the first start). The
Console keeps 7 daily SQLite snapshots in `/var/lib/kafka3o-console/backups`.

```bash
./deploy/kubernetes/secured-test/deploy.sh      # build, deliver, save rollback copy, replace the pod
./deploy/kubernetes/secured-test/rollback.sh    # restore the saved shared-token deployment
```

`deploy.sh` saves the previous deployment once to
`~/kafka3o-rollback/kafka3o-manual-shared-token.json` on the node (server fields
removed). Restore a Console snapshot by scaling the deployment to 0, copying a
snapshot over `/var/lib/kafka3o-console/console.sqlite` (owner uid 1000, mode
0600; the volume root stays 2770 so `fsGroupChangePolicy: OnRootMismatch` never
re-chmods the owner-only database) and scaling back to 1. Cluster classification is held only by the
Console: `kafka-b` is Production and `kafka-a` non-Production.

## Kafka Connect (M12)

`gateway-a` reads the test Kafka Connect worker at
`http://kafka-connect.kafka3o-connect-test.svc.cluster.local:8083`
(`KAFKA3O_CONNECT__URL`); `gateway-b` has no Connect URL, so Kafka B's Connect
tab says "not configured". The worker itself is described in the UI repository's
[kafka-connect-api discovery](../../../../Kafka3O-UI/spec/discovery/kafka-connect-api.md)
and runs in its own namespace on Kafka A only. Remove it with
`kubectl delete namespace kafka3o-connect-test` and delete the
`kafka3o-connect-configs`, `kafka3o-connect-offsets` and `kafka3o-connect-status`
topics on Kafka A.

## Backups (M13)

`gateway-a` creates topic backups as Aiven S3 sink connectors on the test
Connect worker, writing to the SeaweedFS S3 test storage in namespace
`kafka3o-backup-storage` (bucket `kafka3o-backups`, prefix `kafka-a/`). The
storage credentials exist only in Secrets (`seaweedfs-s3-config`,
`kafka-connect-backup-s3`) and the Connect worker's environment. Setup and the
connector recipe are in the UI repository's
[s3-backup-connectors discovery](../../../../Kafka3O-UI/spec/discovery/s3-backup-connectors.md).
Kafka B has no backup setting.

The Gateway lists backup objects with a separate read-only SeaweedFS identity
(actions `Read`, `List`) from the optional Secret `kafka3o-backup-read` (keys
`access-key`, `secret-key`) in `kafka3o-test-clusters`. Without it, the backup
list shows the storage summary as unknown.


## Prometheus metrics (M15)

gateway-a serves Prometheus metrics on a second TLS listener, `127.0.0.1:9464`
inside the pod, at `/metrics` only. Scrapers send the token from the Secret
`kafka3o-metrics-token` (key `token`) as `Authorization: Bearer <token>`.
`deploy.sh` generates that Secret on the node the first time and never prints
it. Kafka B has no metrics listener. Without a Prometheus server on EKS-D, the
endpoint is checked with `curl` through a port-forward.

Offsets and lag per partition are on by default:

| Metric | Labels | Written |
|---|---|---|
| `kafka3o_consumer_group_partition_lag` | `group`, `topic`, `partition` | When the lag is known |
| `kafka3o_consumer_group_partition_committed_offset` | `group`, `topic`, `partition` | When the group has a valid commit |
| `kafka3o_consumer_group_partition_lag_unknown` | `group`, `topic`, `partition`, `reason` | Always 1, only when the lag is not known |
| `kafka3o_topic_partition_end_offset` | `topic`, `partition` | For every partition Kafka answered |

`reason="out_of_range"` means the committed offset is no longer in the log, for
example because retention deleted messages the group had not read: alert on it.
`no_commit` means the group never committed there; `unavailable` means Kafka did
not answer. Set `KAFKA3O_METRICS__PARTITIONS=false` to turn all four off.

## Cognito sign-in (M24)

Cognito is off until the optional Secret `kafka3o-console-cognito` exists. The
Console reads every `KAFKA3O_CONSOLE_COGNITO_*` setting from it, and Cognito
returns the browser to `KAFKA3O_CONSOLE_PUBLIC_ORIGIN`, the forwarded front at
`http://localhost:5173`.

1. On the User Pool's confidential app client (authorization code grant,
   `openid` scope), add the callback URL
   `http://localhost:5173/auth/cognito/callback` and the sign-out URL
   `http://localhost:5173/`.
2. Run `configure-cognito.sh <region> <user-pool-id> <app-client-id>
   <managed-login-domain-url>` and type the app-client secret when asked. It
   keeps existing encryption keys or generates new ones, and prints no secret.
3. `kubectl -n kafka3o-test-clusters rollout restart deploy/kafka3o-manual`;
   the Console logs `Cognito sign-in available` once discovery succeeds.
4. As a global ADMIN, map a Cognito group (for example `kafka3o-viewers`) to a
   role in Administration; a Cognito user with no mapped group gets no access.

Deleting the Secret and restarting turns Cognito off again; local sign-in is
unaffected throughout.

## Public host name

The front also listens on the pod IP, behind the Service `kafka3o-ui`
(`service.yaml`, NodePort `30573` on eksd-01, applied by `deploy.sh`). It selects
only `app.kubernetes.io/name: kafka3o-manual`, so it survives redeploys. Plain
HTTP: put a TLS reverse proxy in front of it that keeps the Host header.

The front refuses every Host except `localhost:5173` and the HTTPS origins listed
in the optional ConfigMap `kafka3o-front-public`, which `deploy.sh` never
overwrites:

```bash
kubectl -n kafka3o-test-clusters create configmap kafka3o-front-public \
  --from-literal=origins=https://kafka.example.org --dry-run=client -o yaml | kubectl apply -f -
kubectl -n kafka3o-test-clusters rollout restart deploy/kafka3o-manual
```

### TLS from the reverse proxy to the pod (M26)

The Go UI server that replaces the front (M26 P138) serves the NodePort over
HTTPS only. Its certificate is in the Secret `kafka3o-ui-tls` (keys `tls.crt`,
`tls.key`, `ca.crt`), made once by `prepare-ui-tls.sh`. Run it on the node after
`kafka3o-front-public` lists the public names:

```bash
./prepare-ui-tls.sh
```

- It creates a dedicated UI CA in `~/kafka3o-ui-ca` (mode 0700) on first use and
  reuses it later. The CA key stays there; only the CA certificate goes into the
  Secret.
- The server certificate (ECDSA P-256, `serverAuth` only, 365 days) names the
  Service `kafka3o-ui` and each host in `kafka3o-front-public`.
- An existing Secret is never changed. To renew, or after adding a public name,
  delete the Secret, run the script again and restart the deployment.

The reverse proxy must connect with HTTPS and check both the certificate and the
name, against the CA certificate the script prints, for example in nginx:

```nginx
proxy_pass https://<node>:30573;
proxy_ssl_verify on;
proxy_ssl_trusted_certificate /etc/nginx/kafka3o-ui-ca.crt;
proxy_ssl_server_name on;
proxy_ssl_name $host;
proxy_set_header Host $host;
```

To check from the node:
`curl --cacert ~/kafka3o-ui-ca/ca.crt --resolve <public-name>:30573:127.0.0.1 -sI https://<public-name>:30573/`.

Cognito returns to the one `KAFKA3O_CONSOLE_PUBLIC_ORIGIN` (`http://localhost:5173`
in `deployment.yaml`); to use Cognito on the public name, change it and register
`https://<name>/auth/cognito/callback` on the app client. Local sign-in works on
every accepted origin. The Console sees every request coming from the front, so
its sign-in throttling applies to all clients together.
