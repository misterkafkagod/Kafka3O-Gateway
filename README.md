# Kafka3O Gateway and Console

**Kafka3O is a multi-cluster console for Apache Kafka.** One web page shows all your clusters side by side:
their health, topics, messages, consumer lag, Kafka Connect, backups and metrics. You can also make the
usual operator changes there, with roles, Production safeguards and an audit trail.

This repository holds the server side, written in Go:

- **Gateway** (`cmd/gateway`): a small, stateless service, one per Kafka cluster. It owns the Kafka
  connection and credentials, close to the cluster, and exposes a typed HTTP API.
- **Console** (`cmd/console`): the single entry point for the browser and the CLI. It handles sign-in,
  roles, Production rules, emergency mode and the audit trail, and forwards each allowed request to the
  right Gateway.

| Repository | What it is |
|---|---|
| [Kafka3O-UI](https://github.com/misterkafkagod/Kafka3O-UI) | The browser console, and the specs for the whole solution |
| **Kafka3O-Gateway** (this one) | The Gateway and the Console |
| [Kafka3O-cli](https://github.com/misterkafkagod/Kafka3O-cli) | `kafka3o`, the same information and actions in a terminal |

## How it fits together

```
   Browser (Kafka3O-UI)          kafka3o CLI
            │                         │
            └──────────┬──────────────┘
                       │ HTTPS: session cookie + CSRF
              ┌────────▼─────────┐
              │  Kafka3O Console │  sign-in (local or Cognito), roles, Production rules,
              │                  │  emergency mode, audit trail (SQLite)
              └────────┬─────────┘
                       │ mutual TLS: the Console vouches for the user
          ┌────────────┼────────────┐
   ┌──────▼─────┐ ┌────▼───────┐ ┌──▼─────────┐
   │ Gateway A  │ │ Gateway B  │ │ Gateway …  │  one per cluster; no database
   └──────┬─────┘ └────┬───────┘ └──┬─────────┘
       Kafka A      Kafka B       Kafka …        (+ Kafka Connect and S3 storage for backups)
```

In secured mode a Gateway accepts only the Console, over mutual TLS. Before any Kafka call, it asks the
Console whether the user may perform this action. The Console therefore cannot be bypassed by calling a
Gateway directly, and a change that the Console refuses never reaches Kafka.

## Features

### Gateway
- **Cluster:** identity, brokers, controller, controller quorum, and per-broker configuration.
- **Topics:** list with partitions, replication factor and approximate size; partitions, offsets and
  configuration; create and delete; edit configuration, with sensitive and restart-required settings
  protected; add partitions; reassign replicas and follow the progress.
- **Messages:** latest, or from a partition offset or a timestamp. Values come as text, JSON or base64,
  with keys and headers. Search in keys and values within a fixed scan limit. Produce a message with a
  key, value and headers.
- **Consumer groups:** state, members, offsets and lag per partition. Reset offsets with a preview; the
  group must be stopped.
- **Kafka Connect:** connectors and tasks with their errors. Pause, resume and restart.
- **Backups:** continuous topic backups to S3-compatible storage through Kafka Connect, built only from a
  fixed set of choices. Restore into the same topic, all of it, a time range, or chosen partitions. The
  restore uses the transform in [`connect-plugins/kafka3o-restore-transform`](connect-plugins/kafka3o-restore-transform/).
- **Metrics:** reported by Kafka itself: disk use, partition health, topic sizes, throughput, consumer
  lag, leader balance, and Connect and backup health. Available as JSON for the UI, and optionally on a
  separate Prometheus `/metrics` listener that needs its own token. Prometheus also gets offsets and lag per
  partition; `metrics.partitions: false` turns those off.
- **Kafka security:** plaintext, or verified TLS 1.2+ with SASL PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512.
- **Honest outcomes:** a change reports whether it succeeded, failed, or may have been applied.

### Console
- **Sign-in:** local accounts with Argon2id passwords, and a temporary password to replace at first
  sign-in. Amazon Cognito SSO uses the authorization code flow with PKCE and a nonce. Sessions are kept on
  the server with CSRF and Origin checks, and can be listed and revoked.
- **Roles:** VIEWER, OPERATOR and ADMIN, granted for all clusters or for one cluster, to users or to
  Cognito groups. Roles add up.
- **Production:** an ADMIN classifies each cluster as Production or non-production. Production is
  read-only until an ADMIN of that cluster turns on **emergency mode**. The ADMIN gives a reason and
  confirms their identity again: their password, or a new sign-in at Cognito with `prompt=login`. The mode
  lasts 30 minutes, for that session and that cluster only.
- **Audit:** sign-ins, access changes, denied actions, emergency mode, and every Kafka change with its
  outcome and reason. A global ADMIN sees every event and a cluster ADMIN sees that cluster's. It can be
  filtered and exported as CSV.
- **Storage:** one SQLite database on a persistent volume. A lock prevents two Consoles from opening the
  same database. Consistent backups are kept with retention.
- **First administrator:** created once, offline, with `console bootstrap` and a single-use secret.

## Repository layout

| Path | Contents |
|---|---|
| `cmd/gateway` | Gateway entry point (`-config path/to/config.yaml`) |
| `cmd/console` | Console entry point (`console serve`, `console bootstrap`) |
| `internal/` | One package per area: `kafka`, `topics`, `groups`, `connect`, `backup`, `metrics`, `httpapi`, `console/…` |
| `configs/config.example.yaml` | Gateway configuration with comments |
| `connect-plugins/` | The Kafka Connect transform used by restores (Java, Maven) |
| `deploy/` | Docker Compose demo, Kubernetes test deployments, and the setup guide for another environment |
| `test/integration/` | Tests against a real Kafka (testcontainers, build tag `integration`) |

## Build and test

Requires Go 1.26.12 (the version the delivery pipeline accepts; Go 1.26 security support ends when Go 1.28 is released, expected February 2027).

```bash
go build -o gateway ./cmd/gateway
go build -o console ./cmd/console
go test ./...                                                  # unit tests
CGO_ENABLED=0 go test -tags integration ./test/integration/... # against Kafka 4.3 in Docker
```

## Run a Gateway

Copy [`configs/config.example.yaml`](configs/config.example.yaml) and run
`gateway -config config.yaml`. You can override any key with a `KAFKA3O_*` environment variable, using
`__` between nested keys (for example `KAFKA3O_KAFKA__BROKERS=broker1:9092`). Secrets come only from the
environment: the Gateway token, the SASL password and the metrics token.

| API (`/api/v1/…`) | |
|---|---|
| `cluster`, `brokers/{id}/config` | Cluster, brokers, broker configuration |
| `topics`, `topics/{topic}`, `…/config`, `…/partitions`, `…/reassignments` | Topics and their administration |
| `topics/{topic}/messages`, `…/messages/search` | Read, search and produce messages |
| `consumer-groups`, `…/{group}/offset-reset` | Consumer groups and offset resets |
| `connect/connectors…` | Kafka Connect |
| `backups`, `backups/{topic}`, `…/restore` | Backups and restores |
| `metrics`, `health/live` | Metrics and liveness |

The Gateway generates an OpenAPI 3.1 description from its code. Errors follow RFC 9457 (problem details).

## Deploy

- **Secured stack (Console, Gateways, UI) on Kubernetes:** follow
  [deploy/kubernetes/secured-test/NEW-ENVIRONMENT.md](deploy/kubernetes/secured-test/NEW-ENVIRONMENT.md).
  It lists every value, Secret and file to adapt, the first-administrator bootstrap, and the optional
  Cognito setup. The current layout is reached through `kubectl port-forward` on `localhost:5173`.
- **Two Gateways with Docker Compose, without the Console, for local development:** see
  [deploy/README.md](deploy/README.md).

## Specs

The specs for the whole solution live in the UI repository, under
[`Kafka3O-UI/spec`](https://github.com/misterkafkagod/Kafka3O-UI/tree/main/spec): roadmap, functional spec
with acceptance criteria, technical spec, and one plan and review per phase.

## License

[Apache-2.0](LICENSE)
