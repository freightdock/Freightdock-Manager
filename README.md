# freightdock-manager

The manager-agent of a Freightdock cluster: the control plane and its database. It owns the cluster's state,
replicated between managers with Raft (openraft), enrols workers and managers with join tokens, keeps a long-lived
mutual-TLS gRPC stream to each worker that connects to it, tracks their health with the other managers, and sends
them commands. One manager is a whole cluster; add managers to survive losing one. The plan, and what has been done, is in
[ROADMAP.md](ROADMAP.md).

```
src/state.rs      the cluster state as a deterministic state machine over log entries
src/store.rs      propose (forwarded to the leader), read, membership; a thin face over Raft
src/raft/         openraft: the log file, the state machine and its snapshot, the network between managers
src/peer.rs       ManagerPeer: Raft, Propose, Join, AddVoter, Heard (manager certificates only, but Join)
src/ca.rs         the cluster CA: manager server and client certificates, worker client certificates
src/tls.rs        the listener (client certificate optional at the handshake), TLS to the other managers
src/grpc.rs       Enrollment and WorkerSession, from freightdock-proto (the Contracts repository)
src/sessions.rs   connected workers and their liveness, merged with what the other managers hear
src/compose.rs    Compose files read into a stack's services (the part a worker can run)
src/stacks.rs     placement of a stack's workloads, and the reconcile of each worker against the state
src/admin.rs      the HTTP/JSON admin API the CLI and the UI use
deploy/           static build, install over ssh, systemd unit
qa/chaos.py       failure tests on a real cluster: partitions, a dead leader, a cut-off worker
```

The repositories, side by side: **Freightdock-Contracts** (the gRPC contract), **Freightdock-Manager** (this), **Freightdock-Worker** (the
worker-agent), **Freightdock-Network** (G9), **Freightdock-UI** (the UI, an image the managers run).

## Try it on one machine

```sh
# terminal 1: a manager that leaves a token for the worker beside it
FREIGHTDOCK_MANAGER_DATA=./data FREIGHTDOCK_MANAGER_ADVERTISE=127.0.0.1:7450 FREIGHTDOCK_MANAGER_LOCAL_WORKER_TOKEN=./data/local-worker.token cargo run

# terminal 2: the worker (from the Worker checkout)
cd ../Freightdock-Worker && FREIGHTDOCK_MANAGERS=127.0.0.1 FREIGHTDOCK_JOIN_TOKEN_FILE=../Freightdock-Manager/data/local-worker.token FREIGHTDOCK_WORKER_DATA=./data cargo run

# terminal 3: look and command
FREIGHTDOCK_MANAGER_DATA=./data cargo run -q -- status
FREIGHTDOCK_MANAGER_DATA=./data cargo run -q -- command <node> '{"op":"ping"}'
FREIGHTDOCK_MANAGER_DATA=./data cargo run -q -- command <node> '{"op":"run_container","workload_id":"web","image":"nginx:alpine"}'
FREIGHTDOCK_MANAGER_DATA=./data cargo run -q -- command <node> '{"op":"remove_container","workload_id":"web"}'
```

## Install

The installer is in [freightdock/Freightdock](https://github.com/freightdock/Freightdock), whose README has the
whole of it. In short, on the first node, as root, with Docker and systemd there:

```sh
curl -fsSL https://raw.githubusercontent.com/freightdock/Freightdock/main/install.sh | sudo sh -s -- first
```

It prints the line for each node after it (`join <manager> FDCT1-...,FDMT1-...`), which becomes a manager and a
worker, a worker only or a manager only (`--as both|worker|manager`, or it asks); `invite` on a manager prints a
new line, `upgrade` takes the newest binaries. It takes the binaries from this repository's releases, built by
`.github/workflows/release.yml`, and checks them against the release's `SHA256SUMS`. This repository's own
`install.sh` runs that one, so the older line naming this repository still works.

From source instead, over ssh from a machine with Docker (Contracts, Network, Manager and Worker checked out side by
side):

```sh
Freightdock-Manager/deploy/build-static.sh                               # -> dist/freightdock-manager, dist/freightdock-worker
Freightdock-Manager/deploy/install-node.sh first  192.0.2.11              # manager + worker: a whole cluster on one node
Freightdock-Manager/deploy/install-node.sh join   192.0.2.12 192.0.2.11    # another manager + worker, joining it
Freightdock-Manager/deploy/install-node.sh worker 192.0.2.21 192.0.2.11    # a worker only
```

It works over `ssh root@<host>`, fetching the tokens itself; `LABELS=key=value,...` sets the worker's labels, and
`UI_IMAGE=<image> UI_ADDRESS=<address>` with `first` runs the UI.

With two managers, losing either stops every change (a majority of two is two), so grow from one manager to three.
Port 7450/tcp must be open between managers and from workers to managers; nothing needs to be open on a worker.

### Removing a manager, and losing most of them

`freightdock-manager manager rm <raft-id|address>` (the ids are in `status`) takes a manager out of the cluster for
good, while a majority is left to agree to it: it is recorded as removed and leaves the Raft membership, and its
raft id is never heard or made a voter again. A removed manager that is still running sees it once the removal
reaches it: it sends its workers away, stops its Raft (so it asks the others for nothing) and logs that it is out.
Uninstall it afterwards (`install.sh uninstall`), or wipe its data
folder before it joins again as a new manager. To swap a manager of three, add the new one first, then remove the
old.

A manager that was down or cut off catches up by itself when it is back: the leader sends it the entries it missed,
or a snapshot when they are gone, and whatever it wrote alone, never committed, is replaced. Nothing needs doing.

With a majority of the managers lost for good (two of three, three of five), nothing can change, not even the
membership: no new manager can join and no lost one can be removed. Bring the cluster back on one manager that is
left:

```sh
systemctl stop freightdock-manager
freightdock-manager recover        # this manager becomes the cluster on its own
systemctl start freightdock-manager
```

It keeps the cluster id, the CA (so every worker's certificate stays good) and the state as this manager held it,
with every entry of its log; whatever only the lost managers held is gone, and commands not yet delivered are
dropped. While no majority is left, the workers fence themselves after their timers (their workloads stop); once the
recovered manager hears them again they are let back in and their workloads start again. The old Raft folder is kept beside it as `raft.lost-<time>`. The lost managers are recorded as removed:
were one to come back, it is not heard. Wipe each (or reinstall it) and join it again, then add managers until there
are three. Run `recover` on one manager only; two would be two clusters.

## The UI

`freightdock-manager ui <image> [address]` runs the Freightdock UI (the Freightdock-UI repository's image) as the
managers' own stack, `freightdock`: one workload, placed on a node like any other and moved when that node fails, on a
one-node cluster too once it is back. Like every stack it is reached on an address of the pool, at
`https://<address>` (port 443 there, the container's 7443): the address given, else the one it has, else the first
of the pool free at 443. That address stays the UI's wherever it runs; nothing answers for it on a node's or a
manager's own address, and with no pool it is refused (`floating add` one first). Its certificate names that address.
`ui status` shows where it runs, `ui off` removes it.

It needs no volume and no token copied by hand: its database is kept by the managers, and its API token is derived
from the cluster CA's key, which every manager holds; the state keeps only the token's hash (API token
`freightdock-ui`, admin). The token, the CA and the managers' addresses reach the UI only in the command that starts
it, filled in by the manager that sends it, never written to the cluster's state. A stack of one's own cannot be called
`freightdock`, and its environment is never filled.

## Settings

| Variable | Default | What |
|---|---|---|
| `FREIGHTDOCK_MANAGER_DATA` | `/var/lib/freightdock-manager` | State log, CA, manager id, admin token |
| `FREIGHTDOCK_MANAGER_BIND` | `0.0.0.0:7450` | The worker API (gRPC, mutual TLS) |
| `FREIGHTDOCK_MANAGER_API_BIND` | `127.0.0.1:7451` | The admin HTTP API, or `off` |
| `FREIGHTDOCK_MANAGER_API_TLS_BIND` | `0.0.0.0:7452` | The same API over TLS for the network (API tokens), or `off` |
| `FREIGHTDOCK_MANAGER_ADVERTISE` | `<hostname>:7450` | Where the others reach this manager, comma separated (the first is its Raft address) |
| `FREIGHTDOCK_MANAGER_JOIN` | | First start only: join the cluster of the manager at `host[:port]` |
| `FREIGHTDOCK_MANAGER_JOIN_TOKEN` | | With it: a token from `manager-token` (`FDMT1-...`) |
| `FREIGHTDOCK_MANAGER_LOCAL_WORKER_TOKEN` | | Leave a worker join token in this file for the worker on this node |
| `FREIGHTDOCK_HEARTBEAT_MS` | `2000` | How often workers send a heartbeat (a cluster setting too) |
| `FREIGHTDOCK_SUSPECT_MS` | `5000` | Silent this long: suspect |
| `FREIGHTDOCK_UNREACHABLE_MS` | `12000` | Silent this long: unreachable (which never means stopped) |
| `FREIGHTDOCK_RELEASES_URL` | this repository's GitHub releases | Where `release fetch` finds a published release: `<url>/<tag>/SHA256SUMS` and `<url>/<tag>/freightdock-{worker,manager}-linux-{amd64,arm64}` |
| `RUST_LOG` | `freightdock_manager=info,warn` | How much it logs |

### The cluster's settings

The timings, fencing and its providers are also the cluster's settings, kept in the replicated state and changed
from the UI's Integrations page, `freightdock-manager settings set k=v ...` (`default` to let one go) or
`PUT /v1/settings`. A value the cluster sets wins on every manager; one it does not set is the manager's own variable,
else the default. `GET /v1/settings` says where each comes from and shows what only a manager's environment sets
(its addresses, data directory, join); the Proxmox token goes in once and never comes back. The workers connected to
a manager are sent a Welcome again when the heartbeat or the fencing timers change, so they take them on the same
stream. `POST /v1/settings/proxmox/fingerprint {url}` reads the certificate the API shows (nothing is sent), and
`POST /v1/settings/proxmox/test` (the settings given, or the ones in use) answers Proxmox's version and each
worker's guest as Proxmox sees it. `POST /v1/settings/redfish/fingerprint {host}` and `POST
/v1/settings/redfish/test` (`{username, password}` or the account in use) do the same for the nodes' BMCs.

| Setting | Variable | Default |
|---|---|---|
| `heartbeat_ms`, `suspect_ms`, `unreachable_ms` | `FREIGHTDOCK_HEARTBEAT_MS`, `_SUSPECT_MS`, `_UNREACHABLE_MS` | 2000, 5000, 12000 |
| `fence`, `auto_authorize` | `FREIGHTDOCK_FENCE`, `FREIGHTDOCK_FENCE_AUTO_AUTHORIZE` | on, on |
| `fence_stop_s`, `fence_storage_s`, `fence_reboot_s` | `FREIGHTDOCK_FENCE_STOP_S`, `_STORAGE_S`, `_REBOOT_S` | 30, 15, 15 |
| `recovery_delay_s` | `FREIGHTDOCK_RECOVERY_DELAY_S` | 0 |
| `shells`; `prepull` (nodes pull ahead the images of what they would take over if another node failed) | | on; on |
| `proxmox` (`{url, fingerprint, token}`) | `FREIGHTDOCK_FENCE_PROXMOX_URL`, `_TOKEN_FILE`, `_FINGERPRINT` | none |
| `redfish` (`{username, password}`) | | none |
| `backup_every_h` (0: none), `backup_keep` | | 24, 7 |
| `backup_passphrase` (set, never shown) | | none: no scheduled backups |

```sh
freightdock-manager settings proxmox https://192.0.2.20:8006 AB:CD:... /root/fence.token
freightdock-manager settings set fence_stop_s=45 recovery_delay_s=default
```

### Private registries

A login per registry, kept with the cluster's state (the password set once and never shown, in a backup like every
other secret). When a workload's image is from that registry (Docker's rule: the first part of the name, when it has
a `.` or a `:` or is `localhost`; else Docker Hub, `docker.io`), the manager that sends the run fills the login in;
it is never kept with the command. A pull from a node's Docker page gets it the same way.

```sh
freightdock-manager registry add ghcr.io my-bot          # the token from stdin or FREIGHTDOCK_REGISTRY_PASSWORD
freightdock-manager registry test ghcr.io
```

### Metrics

`GET /v1/metrics` answers in Prometheus' text format, from any manager, for the whole cluster as it knows it: the
managers and the leader, each node's health, fencing state, CPU, memory and containers, each stack's workloads wanted
and running, each storage's health and space per node, the floating addresses, the notification channels that fail.
A read token is enough; scrape the TLS API with the cluster CA:

```sh
freightdock-manager api-token create prometheus read     # the token once
freightdock-manager ca > /etc/prometheus/freightdock-ca.pem
```

```yaml
scrape_configs:
  - job_name: freightdock
    scheme: https
    authorization: {credentials_file: /etc/prometheus/freightdock.token}
    tls_config: {ca_file: /etc/prometheus/freightdock-ca.pem, server_name: manager.freightdock.internal}
    static_configs: [{targets: ["manager-1.example:7452"]}]
```

Each manager answers for all of it, so one target is enough; list them all to keep the scrape when one is down (the
`manager` label tells them apart).

### Notifications

Channels (a webhook, e-mail over SMTP, an ntfy topic, a Gotify server) kept with the cluster's state, each telling the
events it chose: a node down or back, fenced, fencing failed, a node waiting to be let back, workloads moved or
stranded, a workload's container that died on its own (not a stop, not a job that ended with 0), a run that failed (a
pull refused, Docker's error), a node's shared storage failing or answering again, a manager down or back, a scheduled
backup that failed. The Raft leader watches and
tells each change once; the same event about the same thing is told at most once in ten minutes (in memory, so a new
leader may tell once more). A webhook's body is JSON (`event, title, message, node, target, at, freightdock`), signed
with its key when it has one: `X-Freightdock-Signature: sha256=<hex HMAC-SHA256 of the body>`. Each channel's one
secret (signing key, token, SMTP password) is set once and never shown; how its last delivery went is kept.

```sh
FREIGHTDOCK_NOTIFY_SECRET=... freightdock-manager notify set ops ntfy topic=cluster-alerts events=all
freightdock-manager notify set mail email host=smtp.example from=cluster@example.org to=ops@example.org events=node.down,fence.failed
freightdock-manager notify test ops
```

### Backups

A backup is the cluster's replicated state (stacks, nodes, storage, settings and secrets, the UI's database) and the
cluster CA with its key, sealed with a passphrase of at least 12 characters (PBKDF2-HMAC-SHA256, 600 000 rounds, to
AES-256-GCM). Without the passphrase it is unreadable; with it, it is the whole cluster, so keep the two apart. The
passphrase is read from `FREIGHTDOCK_BACKUP_PASSPHRASE` or the first line of stdin, never taken as an argument.

```sh
freightdock-manager backup /root/cluster.fdbk            # one now, from the running manager
freightdock-manager settings backup-passphrase           # scheduled backups: each manager writes to <data>/backups/
freightdock-manager settings set backup_every_h=12 backup_keep=14
```

To bring a lost cluster back, on a new manager before its first start:

```sh
freightdock-manager restore /root/cluster.fdbk           # the CA in place, the state staged in <data>/restore.json
systemctl start freightdock-manager                      # as a new cluster's first manager (no FREIGHTDOCK_MANAGER_JOIN)
```

It starts as the cluster it was: the same identity and CA, so the workers' certificates are still good; point their
`FREIGHTDOCK_MANAGERS` at it if its address changed, then join the other managers to it. Commands that were not yet
sent are expired, never sent twice. A data folder where a manager has already run is refused.

## Admin API

All under `http://127.0.0.1:7451`, with `Authorization: Bearer <data>/admin.token`, or over the network at
`https://<manager>:7452` with an API token (`freightdock-manager api-token create <name> [read|admin]`, kept by the
managers only as its hash, good at every manager; a read token only reads). The TLS certificate is the cluster CA's
(`freightdock-manager ca` prints it), for the name `manager.freightdock.internal` whatever address reaches the manager:
a client trusts that CA alone and checks that name. `GET /v1/health` and `GET /v1/ca` need no token.

| | |
|---|---|
| `GET /v1/cluster` | cluster id, manager id, managers, Raft members (voter, leader, online as this manager hears them), `quorate`, applied index, CA fingerprint |
| `GET /v1/nodes`, `GET /v1/nodes/{id}` | nodes with their last report, labels (`labels` set here, `all_labels` merged), live health (from any manager that hears them) and `worker_outdated` (its worker older than this manager); one node also with `containers`, as it last reported them |
| `PUT /v1/nodes/{id}/labels` | `{"labels": {...}}`: the node's labels, all of them |
| `POST /v1/nodes/{id}/authorize` | lets a node that came back fenced run workloads again |
| `GET /v1/nodes/{id}/drain`, `POST`, `DELETE` | how a drain goes; drain the node (it takes no new workloads, and what may move moves off it live); end the drain. Each answers `{draining, on_node, leaving, staying: {workload: why}, done}` (see Moving workloads) |
| `POST /v1/workloads/{id}/move` | `{"node"?, "force"?}`: move a workload to that node (id, `name` label or hostname), or where placement puts it; 409 with why when the node may not take it, or, unless forced, when it is pinned or keeps its data on its node. Answers `{workload, node, hostname, live, from}` |
| `DELETE /v1/nodes/{id}` | forget a node: its certificate opens nothing more, its stream is cut |
| `POST /v1/join-tokens` | `{"ttl_s": 86400}` gives `{"token": "FDCT1-..."}`, for a worker |
| `POST /v1/manager-tokens` | `{"ttl_s": 3600}` gives `{"token": "FDMT1-..."}`, for a manager |
| `GET /v1/events?after=&node=` | recent node events |
| `GET /v1/recoveries?stack=` | the recovery history, newest first |
| `GET /v1/nodes/{id}/docker?action=&target=` | a look at the node's Docker through its worker, now: `info`, `containers`, `container` (inspect), `logs` (`tail`, `timestamps`), `images`, `volumes`, `networks`. Not in the log; asked through the manager that holds the node's stream |
| `GET /v1/nodes/{id}/shell?container=&cols=&rows=` | a shell as a WebSocket, the admin token only: a login shell as root on the node, or with `container` bash (else sh) in that container. Output as binary messages and the end as text `{"end":{"exit_code","error"}}`; typed input as binary, a resize as text `{"resize":{"cols","rows"}}`. `check=1` only says whether it may be opened (204). Refused while the cluster's `shells` setting is off, or for the host when the node's owner set `FREIGHTDOCK_WORKER_HOST_SHELL=off`. Nothing typed is kept; the opening is an event |
| `GET /v1/release` | the cluster's release (version, architecture, each binary's `sha256` and `size`, where it came from), `here` (whether this manager has each binary yet), the running or last `upgrade` with its steps, and every manager's and worker's version (`managers`, `nodes`) |
| `PUT /v1/release/{worker,manager}?version=&arch=` | a binary of the release, the body as it is (a Linux binary, up to 256 MB; the admin token only): kept here under its checksum, and the release made (or completed, for the same version and architecture) with it. The other managers copy it within seconds |
| `POST /v1/release/fetch` | `{tag}`: a published release (`FREIGHTDOCK_RELEASES_URL`), both binaries for this manager's architecture, each checked against the release's SHA256SUMS before it is kept (the admin token only) |
| `POST /v1/upgrade` | `{by?}`: the upgrade to the release starts (202, `{steps}`); 409 without a release, or with every node on it already. The admin token only |
| `POST /v1/upgrade/stop` | `{by?}`: the running upgrade stops; the step under way finishes on its node, no other starts |
| `POST /v1/nodes/{id}/docker` | `{action, target, params}`: a change to it: `container.start`, `.stop`, `.restart`, `.remove` (`force`), `image.remove`, `image.pull` (`image`), `images.prune`, `volume.remove`, `network.remove`. The worker refuses the cluster's own (labelled `io.freightdock.managed`): they belong to their stack |
| `GET /v1/registries` | the private registries the cluster has a login for (`host`, `username`), never a password |
| `PUT /v1/registries/{host}`, `DELETE /v1/registries/{host}` | `{username, password}`: a registry's login (the password kept when left out), or taken away. `host` as images name it: `ghcr.io`, `registry.example:5000`, `docker.io` |
| `GET /v1/notifications` | the notification channels (never a secret, `has_secret` instead, with `last_sent_at` and `last_error`), the `events` the cluster tells and the `kinds` |
| `PUT /v1/notifications/{name}`, `DELETE /v1/notifications/{name}` | `{kind, enabled, events, config, secret?}`: a channel set whole (the secret kept when left out, none when empty), or taken away |
| `POST /v1/notifications/{name}/test` | sends a test through the channel as set; a failure is a 502 with why, without the address's query |
| `POST /v1/registries/{host}/test` | `{username?, password?}`: signs in as Docker would (v2, Basic or a Bearer token), with the login given or the one set; nothing is pulled |
| `POST /v1/backup` | `{"passphrase"}`: a sealed backup of the cluster now, as a download (kept nowhere) |
| `GET /v1/backups`, `GET /v1/backups/{name}` | this manager's scheduled backups (`name`, `taken_at`, `size`, `manager`), newest first; one as a download |
| `GET /v1/metrics` | the cluster's metrics, Prometheus' text format (see Metrics) |
| `GET /v1/api-tokens`, `POST /v1/api-tokens`, `DELETE /v1/api-tokens/{id}` | API tokens: `{"name", "role": "read" or "admin"}` gives the token once |
| `GET /v1/ca` | the cluster CA's certificate (PEM), no token |
| `GET /v1/floating`, `POST /v1/floating`, `DELETE /v1/floating/{address}` | the pool of floating addresses (G10.3), each with its holder and what stacks expose on it; `{"address"}` adds one (400 if not a LAN's unicast IPv4 address outside 10.240.0.0/16, 409 if there) or a range, `192.0.2.10-20` or `192.0.2.8/29` (at most 1024, those already there kept), answering `{"added": n}`; an address is announced on the LAN only once a stack exposes on it; one in use is not removed (409) |
| `PUT /v1/stacks/{name}/exposures` | `{"exposures": [{"service", "container_port", "protocol", "address", "port"}]}`: what the stack exposes on the pool (G10.5), all of it; a port is unique per address and protocol; answers the stack |
| `GET /v1/ui-db?after=` | the UI's database (admin token): its snapshot and changes, or only the changes after `after` |
| `POST /v1/ui-db/changes`, `PUT /v1/ui-db/snapshot` | `{"seq", "data"}`: the next change only (else 409); `{"head", "data"}`: a snapshot at the latest change only |
| `GET /v1/ui`, `PUT /v1/ui`, `DELETE /v1/ui` | the UI: on or off, its image and its stack; `{"image"}` runs it or moves it to that image; off |
| `POST /v1/nodes/{id}/commands` | `{"op": "ping"}` and the other ops; answers the command (202) |
| `GET /v1/commands?node=`, `GET /v1/commands/{id}` | commands and their status |
| `GET /v1/stacks`, `GET /v1/stacks/{name}` | stacks with each workload's node, status, container and last command; one with its Compose file |
| `POST /v1/stacks` | `{"name", "compose", "nodes"?, "exposures"?}`: make or change a stack, on the nodes named (ids, `name` labels or hostnames; `[]` any, left out as it was) with its exposures on the pool (left out: as they were); answers it and the file's warnings |
| `POST /v1/stack-check` | the same body, changing nothing: the services with the ports the file asks for, the warnings, the nodes resolved, and where the new workloads would go (`placements`) or why not (`unplaced`) |
| `POST /v1/stacks/{name}/start`, `/stop`, `/restart`; `DELETE /v1/stacks/{name}` | run, stop, restart (stop, and the reconcile starts it) or remove |
| `GET /v1/storage` | the cluster's shared storage (G11): each with its driver's capabilities and the volumes on it, with the node holding each volume for one writer, and `health`: each node that made it ready, by name, with `ok`, `error`, `free_bytes`, `total_bytes`, `probe_ms` and `at` |
| `GET /v1/usage` | what the disks hold, by stack (the UI's Storage page): each node's disk (`total_bytes`, `used_bytes`, `free_bytes`), its stacks largest first (`containers_bytes`, `volumes_bytes`), images, volumes no stack mounts, build cache and the rest; each shared storage's size from its newest probe and each stack's folders on it with their size, from the newest measure (`null` when nobody measured). Workers measure every 5 minutes: Docker's own numbers, and a walk of each shared folder their containers bind |
| `POST /v1/storage`, `DELETE /v1/storage/{name}` | `{"name", "driver": "nfs"\|"path", "source", "options"?}`: add storage; take it away (refused while a stack keeps a volume on it) |

### Stacks

What a stack's services are reached on from outside the cluster, and nothing else leaves it: an **exposure** on a
pool address (`freightdock-manager stack expose app web:80=192.0.2.10:443`, or the UI), answered on that address
only, the port its own there so other stacks may use it on other addresses. Anything else is internal, reached by
name inside the stack. A Compose file's `ports:` open nothing, on a node's own address or anywhere: they are what the
file asks for, which the UI offers to expose on the pool when it deploys the stack (two stacks may both ask for 80).
The UI too: nothing a container serves is answered on a node's or a manager's own address. The address and port
follow the workloads wherever they run.

A stack may be given the nodes it runs on (`stack deploy app app.yml --on edge1,edge2`, by id, `name` label or hostname, or the UI): its
workloads are placed only there, moved there when the list changes, and wait (unplaced) while none of them can take
them. None given, it runs on any healthy node.

A stack is a Compose file. Its services become workloads, one per replica, with the id `<stack>.<service>.<n>`; the
manager that takes the deploy places each new one on a healthy node with Docker that meets its constraints, has its
room for its reservation (and, off the overlay, the managers' own stack's host port free), on the nodes chosen for the
stack if any, preferring nodes that meet its preferences, then spread over a label,
then away from its other replicas, then the least loaded. From then on the manager each worker is connected to
compares what the worker reports in every heartbeat with what the state says and sends a command for the difference:
run (a missing container, one made for an older spec, one not on its overlay address, or one that exited and its
restart policy runs again), stop (a stopped stack), remove (a stack container the state no longer holds). One
command per workload at a time; a run again waits the policy's delay (5 s by default), doubling to 5 minutes, and
stops after its `max_attempts` (none by default) until the workload has run for its `window` (10 s). The count is
each manager's own, in memory: a manager that restarts counts again. Supported Compose: `image`, `command`,
`environment`, `labels`, `ports` (ranges too: each port of the range), `volumes` (named or absolute),
`container_name`, `restart` (`no`, `always`, `unless-stopped`, `on-failure[:N]`), `deploy.replicas`,
`deploy.restart_policy` (`condition`, `delay`, `max_attempts`, `window`), `deploy.placement` (`constraints` such as
`node.labels.ssd==true` or `node.hostname!=old`; `preferences` with `spread: node.labels.<key>` or
`prefer: <constraint>`), `deploy.resources` (`limits` on the container, `reservations` for placement),
`x-freightdock: {ha: false}` (pinned) and `x-freightdock: {apart: [db, other-stack/db]}` (never on a node with
those services' workloads, both ways); `depends_on` and `healthcheck` are set aside with a warning, and any other
key is refused by name. Variables (`$VAR`, `${VAR}`, `${VAR:-default}` and Compose's other forms) are filled from
the stack's env file, as is an environment name given with no value. A workload whose node no longer meets its
constraints (its labels changed) is put on one that does, by the leader, without a deploy; one with nowhere to go
stays. The CLI: `freightdock-manager stack deploy|ls|ps|start|stop|restart|rm`.

Each stack has a number, as a Proxmox VM has one: the first is 100, a stack keeps its number while it lives, and a
number is never given again, so a permission given on a stack never reaches another made later under its name.
`stack ls` shows it, and `GET /v1/stacks/{id}` finds a stack by it.

A deploy may give options beside the file, kept with the stack, each left out as it was: `--description <text>`,
`--env-file <file>`, `--selector zone=a,disk!=hdd` (node labels every workload needs), `--mode
stateless|pinned|shared:<storage>|file` (every workload moves with local volumes; waits for its node; moves with its
named volumes on that storage, one writer; or as the file says) and `--name <service>=<name>` (a container name of
its own, over `container_name`: one workload's in the cluster, `-<n>` added per replica when it has more, and a name
for it inside the stack). The API takes the same as `description`, `env`, `selector`, `mode`
(`{"kind": "shared", "storage": "nas"}`, null for the file) and `names`, and `"stopped": true` makes or changes it
stopped: placed, and run only once it is started (an import of a stack that still runs where it came from).

Finished commands are dropped from the state an hour after they finished, or past the newest 1000, each workload's
latest kept.

### Fencing

A node the cluster no longer hears is fenced before anything it ran is trusted to be gone. The worker fences itself:
with no manager contact for N seconds it stops its managed containers and refuses new ones; after N+X+Y it reboots the
host (`FREIGHTDOCK_FENCE_REBOOT=if-needed`, the default, only when a container would not stop; `always`; `never`).
systemd's watchdog (`WatchdogSec=30` in the unit) restarts a worker that hangs, and a restarted or rebooted worker
starts fenced. The leader manager follows each unreachable node: fencing requested, in progress, then fenced, either
presumed (its timers have run out, plus 10 s) or proven by a provider. A node that comes back fenced waits for
authorization (`freightdock-manager authorize <node>`, the UI, or by itself when `FREIGHTDOCK_FENCE_AUTO_AUTHORIZE` is
on); a node heard again before it fenced is simply at rest again. Managers cut off from the quorum drop their workers'
sessions, so those workers fence.

A node labelled `fence.provider=proxmox`, `proxmox.node=<pve node>`, `proxmox.vmid=<id>` (and `proxmox.type=lxc`, the
default, or `qemu`) is powered off through the Proxmox API instead, and is fenced once Proxmox says the guest is
stopped; a failure is tried again after a minute. The API token needs `VM.PowerMgmt` and `VM.Audit` on the guest and is read from a
file; the server's certificate is pinned by its SHA-256 fingerprint. A token that can do nothing else:

```sh
pveum role add FreightdockFence --privs "VM.PowerMgmt,VM.Audit"
pveum user add freightdock-fence@pve
pveum user token add freightdock-fence@pve fence --privsep 1     # prints the secret once
for id in 201 202; do                                             # the workers' guests
  pveum acl modify /vms/$id --users freightdock-fence@pve --roles FreightdockFence
  pveum acl modify /vms/$id --tokens 'freightdock-fence@pve!fence' --roles FreightdockFence
done
openssl x509 -in /etc/pve/local/pve-ssl.pem -noout -fingerprint -sha256
```

A bare-metal node is powered off through its BMC (iDRAC, iLO, XClarity or any other Redfish service) when it is
labelled `fence.provider=redfish`, `redfish.host=<host[:port]>` (443 when not given) and `redfish.fingerprint=<the
BMC certificate's SHA-256>`, plus `redfish.system=<id>` when the BMC manages more than one system. The leader sends
`ForceOff` to the system's `ComputerSystem.Reset` action and calls the node fenced once the BMC says its
`PowerState` is `Off`; an accepted reset is no proof. The cluster holds one account for its BMCs (the `redfish`
setting; its password is never shown), which needs the right to reset the system (iDRAC: the Operator role).

```sh
freightdock-manager settings redfish fingerprint 192.0.2.31        # the certificate the BMC shows, to pin
freightdock-manager label <node> fence.provider=redfish redfish.host=192.0.2.31 redfish.fingerprint=AB:CD:...   # all its labels
freightdock-manager settings redfish fence                         # the account; its password on stdin
freightdock-manager settings redfish test                          # each BMC's system and power state
```

| Variable | Default | |
|---|---|---|
| `FREIGHTDOCK_FENCE` | `on` | Managers: follow and fence unreachable nodes. Workers: fence themselves |
| `FREIGHTDOCK_FENCE_STOP_S`, `_STORAGE_S`, `_REBOOT_S` | `30`, `15`, `15` | N, X and Y; the managers send theirs to each worker |
| `FREIGHTDOCK_FENCE_AUTO_AUTHORIZE` | `on` | Authorize a node that came back fenced by itself |
| `FREIGHTDOCK_FENCE_REBOOT` | `if-needed` | Worker: `if-needed`, `always` or `never` |
| `FREIGHTDOCK_FENCE_PROXMOX_URL` | none | e.g. `https://pve:8006` |
| `FREIGHTDOCK_FENCE_PROXMOX_TOKEN_FILE` | none | A file holding `user@realm!name=secret` |
| `FREIGHTDOCK_FENCE_PROXMOX_FINGERPRINT` | none | The server certificate's SHA-256, `AA:BB:...` |
| `FREIGHTDOCK_RECOVERY_DELAY_S` | `0` | How long a node stays fenced before its workloads move |

Each of these but `FREIGHTDOCK_FENCE_REBOOT` (a worker's own) is also a cluster setting (above), which wins.

### Recovery

Once a node is fenced (and `FREIGHTDOCK_RECOVERY_DELAY_S` has passed), or comes back fenced, the leader places its
stateless workloads, and those whose volumes are all on shared storage, on other nodes as a deploy would. A workload
with a volume on its node waits for it (its data is there), and so does a pinned one (`x-freightdock: {ha: false}`);
one with nowhere to go is tried again each second.
A node that could not pull a workload's image (its last run there failed in the pull, or a pre-pull could not get
it) is passed over for it, and a workload left on one moves to a node that can: an image built on some nodes and
never pushed goes only where it is. A failed pre-pull is tried again every round, so loading the image by hand
makes the node a candidate again; a failed run counts until its command is pruned (an hour).
When the node runs again, the workloads that moved are removed from it. `freightdock-manager recoveries [stack]`
shows what moved where and what stayed and why.

### Moving workloads

A workload is moved on request with `freightdock-manager move <workload> [node]` (or `POST
/v1/workloads/{id}/move`, or the UI). It goes to the node named, or with none where placement would put it, never to
a node that would not keep it (one that fails its constraints, has no room, is unhealthy, being fenced or drained).
The move is **live**: the new node starts its copy at once while the old one keeps serving, and the overlay and the
pool's exposures still send its address to the old node, until the new copy runs on the current spec. Then the
traffic goes to the new node and the old copy is removed. If the new copy never runs (its image cannot be pulled,
say), the old one keeps serving; move it back to end the move. The process is started anew, not carried over with
its memory: connections open to the old copy end when it is removed. A writer on a volume for one (`access: one`)
cannot run twice, so it moves stop-first: the old copy stops and lets go of the volume, then the new one runs. A
pinned workload, or one with a volume on its node, is refused unless `--force` (`"force": true`), which leaves that
data behind.

`freightdock-manager drain <node>` (or `POST /v1/nodes/{id}/drain`, or the UI) drains a node for maintenance: it
takes no new workloads, and the leader moves everything that may move off it, live, each to where placement puts it.
What is pinned or keeps its data there stays, and the drain says why; what has nowhere to go yet is tried again
every 5 seconds. `drain <node> status` says how it goes, `done` once only what stays is left; `drain <node> off`
ends it, and what moved stays where it went. A drain survives a change of leader, as it is kept in the state.

### Shared storage

Storage is given to the cluster once, and a stack keeps a named volume on it from its Compose file:

```sh
freightdock-manager storage add nas nfs 192.0.2.50:/export/freightdock vers=4.2,hard   # the workers mount it
freightdock-manager storage add shared path /mnt/shared   # a directory already shared on every node
```

```yaml
services:
  db:
    image: postgres:17
    volumes: ["pg:/var/lib/postgresql/data"]
volumes:
  pg:
    x-freightdock: {storage: nas}                # access: one (the default) or many
```

The volume is the directory `<stack>/<volume>` on the storage, or the folder its `x-freightdock` names
(`{storage: nas, path: apps/ntfy/data}`: up to 8 parts of letters, digits and `. _ -`, none starting with a dot). Two
volumes never share a folder on one storage or have one inside the other: a deploy that would is refused, naming the
other. The folder is made by the worker the first time a workload with the volume starts there, never before. An `nfs` storage is mounted by the worker at
`<data>/storage/<name>` the first time a workload needs it; a `path` storage is only looked for (a mount the host
has, or a bind mount into a container that cannot mount NFS itself, such as an unprivileged LXC). A volume for one
writer (`access: one`, a database's files) is used by one workload, and the managers lease it to one node at a time:
a workload that moves runs on its new node only once the old one let the volume go (its container there is gone) or
is fenced. `access: many` is for what the application itself keeps safe to share. A fencing worker makes its
mounted storage (`nfs`, `smb`, `cephfs`) read-only and then unmounts it once its workloads are stopped
(`FREIGHTDOCK_FENCE_STORAGE_S` after): read-only first, because a lazy unmount only hides the tree from new opens and
a process still holding a file could otherwise go on writing; a `path` storage is the host's to
take away, so with one a provider such as Proxmox is what makes a fenced node let go of it. A plain named volume
stays local to each node, as before.

Each worker also says which storage it can mount at all: nothing inside an unprivileged container (a user namespace,
where the kernel lets nothing be mounted), and otherwise the NFS, CephFS and SMB clients its kernel has (`mount.nfs`
too, for NFS). A stack with volumes on storage a node cannot mount is never placed there, and a deploy limited to such
nodes is refused with the reason ("w1 cannot mount storage ceph (cephfs): it runs in a user namespace (an
unprivileged container)"), shown by the deployer before anything runs. A worker too old to say is tried.

Each worker probes the storage it has made ready every 15 seconds: an `nfs` export must still be mounted at its root
(else a write would land on the node's own disk), its free space is read, and a small file is written, synced, read
back and removed. A probe that hangs (an NFS server gone) is reported after 10 seconds and no second one is started
beside it. `storage ls` and the UI show each node's answer; a node whose storage fails takes no new workload with
volumes on it, while those already there stay, and the leader tells `storage.unhealthy` and `storage.back` through the
notification channels.

Workers in unprivileged Proxmox LXCs cannot mount NFS. Mount the export on the Proxmox host (a systemd mount unit,
so nothing in the cluster-wide `storage.cfg` changes), bind it into each worker and add it as a `path` storage:

```sh
pct set 201 -mp0 /mnt/freightdock,mp=/srv/freightdock            # on the host, for each worker
freightdock-manager storage add nas path /srv/freightdock
```

The LXC's root writes as uid 100000 on the export, so the export has to let it (its owner, or open permissions).

#### SMB

An `smb` storage is an SMB share (Samba, Windows, a NAS) the workers' kernels mount themselves, with no cifs-utils
on the node. Its source is `//host/share`, maybe with a path in it; its options name the user (`username=`, and
`vers=`, `domain=` and the like as the kernel's client takes them) or say `guest`. The password is read from a file,
so it is on no command line; it is kept in the replicated state, never shown, and goes to a worker only with the
command that runs a workload on the share, into the mount call itself. The kernel resolves no names, so the worker
looks the host up and passes its address (`ip=`) unless the options give one.

```sh
freightdock-manager storage add files smb //192.0.2.60/freightdock username=freightdock,vers=3.1.1 files.pw
freightdock-manager storage password files files.pw      # a new password later
```

An SMB server has no fencing of its own here: as with NFS, a fenced worker takes its own writes away (read-only,
then unmounted), and a provider such as Proxmox is what proves it.

#### CephFS

A `cephfs` storage is a CephFS the workers' kernels mount themselves (no Ceph packages on the node). Its source is
the monitors' addresses (IPs, the kernel resolves no names) and a path, its options name the client and the
filesystem, and its keys are read from files so they are on no command line; they are kept in the replicated state,
never shown, and go to a worker only with the command that needs them (the mount key into the mount call itself):

```sh
freightdock-manager storage add ceph cephfs 192.0.2.1,192.0.2.2,192.0.2.3:/ name=freightdock,fs=fs1 \
    freightdock.key fd-fence fd-fence.key
freightdock-manager storage keys ceph freightdock.key [fd-fence fd-fence.key]     # new keys later
```

The second client is for fencing: once a node is fenced (proved, or presumed after its own timers ran out) the
leader has a healthy worker evict that node's mounts (`ceph tell mds.<fs>:0 client evict` of the node's hostname and
the storage's client, run in a throwaway container of the Ceph image, `quay.io/ceph/ceph:v20` unless the storage
names another). Ceph blocklists what it evicts: a node whose fencing failed, or that was cut off from the managers
but not from Ceph, writes nothing more, and the files it held are free at once instead of after the MDS's session
timeout. Nothing is evicted while a node is only unreachable, so a short blip breaks no mount, and a later mount is a
new session, so nothing has to be undone when the node comes back. Without a fencing client the node's own fencing
is all: the worker's forced unmount, which on CephFS aborts the session and fails every write still under way.

The keys, made on the Ceph cluster:

```sh
ceph fs authorize fs1 client.freightdock / rw                               # the mount key
ceph auth get-or-create client.fd-fence mon 'allow r' mds 'allow * fsname=fs1'   # the fencing key
```

Freightdock can also make the Ceph cluster itself, on workers that are VMs or machines (a container's disks are its
host's, so a container offers none): pick the nodes and their empty disks (`disks <node>` lists them, with why one
is not free) and the leader runs the steps one at a time, each a command to one worker that runs cephadm on its host
(fetched from download.ceph.com into the worker's data directory; lvm2 installed if missing). It prepares each node,
bootstraps on the first (no dashboard, no monitoring stack; one node alone gets cephadm's single-host defaults),
trusts cephadm's key on the others and adds them, places 1, 3 or 5 monitors and two managers, keeps two copies with
two nodes, gives the OSDs a third of each node's memory, makes an OSD of each disk, the filesystem, and the clients'
keys, which become a `cephfs` storage of the name given and are kept nowhere else (not in the command's record). The
steps are in the replicated state, so a new leader goes on; a failed step says why, and `ceph retry` goes on from
it once the cause is fixed. The UI does the same from its Integrations page (Set up Ceph, under the shares).

```sh
freightdock-manager disks <node>
freightdock-manager ceph setup ceph fs1 <node-a>=/dev/vdb <node-b>=/dev/vdb,/dev/vdc <node-c>=/dev/vdb
freightdock-manager ceph            # how it goes;  ceph retry | ceph clear
```

Ceph 20 (tentacle) makes keys of a newer type (they start `Ag`) that the Linux kernel's client does not take yet
(7.0 says "secret is not valid base64"). The mount key has to be of the older type, which Ceph makes only once its
monitors allow it (it then warns `AUTH_INSECURE_*`); the fencing key, used by the Ceph image, may stay new:

```sh
ceph mon set auth_allowed_ciphers aes256k,aes
ceph config set mon mon_auth_allow_insecure_key true
ceph auth rotate client.freightdock --key_type aes
```

## Build

```sh
cargo test                 # unit tests, and tests/cluster.rs: real managers in one process
cargo clippy --all-targets -- -D warnings
```

## Upgrades

The cluster upgrades itself: give it a release, then start an upgrade, from the UI's Upgrades page or here.

```sh
freightdock-manager release upload worker ./freightdock-worker 1.1.0     # or: release fetch v1.1.0
freightdock-manager release upload manager ./freightdock-manager 1.1.0
freightdock-manager upgrade start
freightdock-manager release                                             # the steps as they go, every version
```

The release (its version and each binary's SHA-256 and size) is in the replicated state; the binaries are files in
each manager's data folder (`releases/<sha256>`), copied from one manager to the others and checked again. The leader
takes one node at a time: every worker not on the version, by name, then every manager, itself last. A worker is sent
the Upgrade command, fetches the binary from its own manager over its session (no way out to the internet needed),
checks it, puts it in place of its own whole (written beside it and renamed) and restarts on it; its containers keep
running. A manager is asked by the leader, and the leader stages its own and goes last, the next leader carrying on.
A step is done when the node is back on the version and healthy (a manager: heard and the cluster quorate), within
three minutes; the first that is not ends the upgrade and leaves the nodes after it as they are. A node that cannot
take it is skipped and said why: a worker older than upgrades (once by hand: `install.sh upgrade`), another
architecture, or one not healthy now.

A manager's unit keeps it from writing `/usr/local/bin` (`ProtectSystem=strict`), so it stages its new binary in its
data folder and the unit's `ExecStartPre=+/usr/local/bin/freightdock-manager upgrade-apply` (run as root) puts it in
place, checked, before it starts. A unit without that line (installed before upgrades) comes back on the old binary
and the step fails, saying so: reinstall the unit once (`install.sh upgrade`). Both binaries restart themselves only
under systemd, which starts them again.

## Failure tests

`tests/cluster.rs` runs real managers in one process; `qa/chaos.py` breaks a real cluster and measures what it does.
It reaches the nodes over ssh, cuts only the managers' ports (7450 to 7452, an nftables table of its own that undoes
itself after `heal_s`) or stops a manager, and while it runs lists every worker's containers each second: a workload
with one replica seen on two nodes at once fails the run, whatever else passed.

```sh
python3 qa/chaos.py cluster.json                 # every scenario, in order
python3 qa/chaos.py cluster.json leader-cut      # one
```

| Scenario | What is done | What must hold |
|---|---|---|
| `leader-dies` | the leader's manager is stopped | the other two elect a leader, take writes, every node is heard again; it comes back with every write |
| `follower-cut` | a follower is cut off from the other managers | a write through it is refused (503), the leader's commits; healed, it catches up and the refused write is nowhere |
| `holder-cut` | the manager holding the most workers' streams is cut off for two minutes | it sends its workers away, the majority hears them all, nothing is fenced for it |
| `leader-cut` | the leader is cut off from the other managers | another leader, the old one refuses writes and says it is not quorate; healed, it has the majority's write |
| `worker-cut` | a worker is cut off from every manager | unreachable, it stops its workloads itself, the managers fence it; what they move runs elsewhere, the rest stays with its reason; healed, it is let back in and the moved workload's old container stays gone |

The config names the hosts and stays out of the repository; the script's header shows it.

GPL-3.0-only, as Freightdock.
