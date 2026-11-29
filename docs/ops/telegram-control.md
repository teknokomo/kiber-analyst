# Restricted Telegram export channel

`kiber-analyst-telegram-control` is an OpenSSH forced-command endpoint for the
Telegram export service identity. It parses `SSH_ORIGINAL_COMMAND` as a fixed
argument list and calls the package exporter API directly. It never invokes a
shell, accepts paths/flags, reads the worker environment, or returns private
filesystem or Telegram message data.

## Commands

```text
export SOURCE_ID [MAX_FILE_SIZE]
resume SOURCE_ID [MAX_FILE_SIZE]
services SOURCE_ID
status SOURCE_ID
budget SOURCE_ID
transfer SOURCE_ID PROJECT
transfer-status SOURCE_ID PROJECT
```

`SOURCE_ID` must be `telegram:<chat_id>:group` or
`telegram:<chat_id>:topic:<topic_id>`. The exporter account must have Telegram
membership and history access for that scope. `MAX_FILE_SIZE` accepts `100MiB`,
`4000MB`, or `4000000000B`; a new `export` defaults to `100MiB`
(`104857600` bytes), and the ceiling is `4000000000` bytes (decimal MB). If
`resume` omits the limit, it retains the validated limit saved in the existing
resume checkpoint (or the original export manifest when no checkpoint has a
saved limit). Pass a value explicitly to request a limit change. The `resume`
command rejects a lowered limit that conflicts with already downloaded files
before changing the checkpoint. It retains completed media and reports
unresolved media by reason.

The wrapper returns filtered status fields and stable error codes. It omits
source paths, raw publisher output, stdout/stderr, Telegram text, credentials,
and environment values. Unknown commands, extra arguments, shell metacharacters,
traversal-like source values and out-of-range sizes fail closed.

## Server installation contract

Install the package and both configurations through the site's normal
deployment mechanism. Put the Telegram CLI session under the dedicated export
service account; do not copy it to the importer. The exporter config must use
the current schema from `../../config/telegram-export.example.json`; the publisher
config must match its storage and free-space budgets. Protect both configs and
the export tree with the modes and owners in
[`telegram-export.md`](../telegram-export.md).

Create a separate SSH key entry for this service identity and bind it to the
fixed executable. A deployment template is:

```text
restrict,command="<absolute-path-to-kiber-analyst-telegram-control>" ssh-ed25519 <public-key> <comment>
```

Do not grant a shell, PTY, forwarding, a worker socket, database access, or the
import tree to the export account. For separate Unix identities, install the
restricted transfer service from
`config/telegram-transfer-service.example.json` and
`deploy/systemd/kiber-analyst-telegram-transfer.service`. Configure the
exporter with `transfer_socket`; set `allowed_export_uids` to the
exporter's numeric UID and expose the socket only to its dedicated group.

The service receives open file descriptors, recomputes sizes and SHA-256 while
copying into a private incoming directory, invokes the existing atomic
publisher, and registers the source through the broker. It verifies the
requested project against the broker's current project list before transfer
and registration checks the grant again. The exporter cannot access the
import tree, broker or worker socket, queue, shell, or credentials. Run the
transfer service as the same unprivileged UID authorized to connect to the
broker socket; never run it as root.

The service does not hold its shared quota lock while waiting for a client
packet or copying a received descriptor. A same-source publication is
serialized separately; other sources and status requests remain serviceable.
An idle socket read is limited to 60 seconds. Heartbeats do not count as package
progress: after 120 seconds without a complete file, the request ends with
`TRANSFER_IDLE_TIMEOUT`. A receiving session also has a six-hour absolute
ceiling (`TRANSFER_SESSION_TIMEOUT`). Status and budget return `TRANSFER_BUSY`
quickly during a quota reservation or atomic publish section instead of waiting
behind it.

At startup, the service removes only abandoned incoming request trees with a
valid service-bound marker and an unlocked per-request lock. Unmarked or
unreadable trees remain in place and count toward `recovery_required`. If an
operation cannot clean its marked request tree because the quota lock is busy,
the tree is retained and reported; a later service startup performs the verified
cleanup. Unknown trees and files are never removed as part of recovery.

The service does not hold its shared quota lock while waiting for a client
packet or copying a received descriptor. A same-source publication is
serialized separately; other sources and status requests remain serviceable.
An idle socket read is limited to 60 seconds. Heartbeats do not count as package
progress: after 120 seconds without a complete file, the request ends with
`TRANSFER_IDLE_TIMEOUT`. A receiving session also has a six-hour absolute
ceiling (`TRANSFER_SESSION_TIMEOUT`). Status and budget return `TRANSFER_BUSY`
quickly during a quota reservation or atomic publish section instead of waiting
behind it.

At startup, the service removes only abandoned incoming request trees with a
valid service-bound marker and an unlocked per-request lock. Unmarked or
unreadable trees remain in place and count toward `recovery_required`. If an
operation cannot clean its marked request tree because the quota lock is busy,
the tree is retained and reported; a later service startup performs the verified
cleanup. Unknown trees and files are never removed as part of recovery.

The older `publisher_executable`/`publisher_config` exporter
configuration remains accepted for installations that already use the
single-UID publisher flow. It does not provide cross-UID isolation. Preserve
the export directory when migrating to the socket-based service.

### Cross-UID control bridge

When the SSH forced-command account differs from the Telegram exporter account,
do not grant it permission to run `sudo env`, a shell, or the exporter executable
with caller-controlled arguments. Install the package's
`kiber-analyst-telegram-control-worker` entry point and allow only that exact
no-argument executable to run as the dedicated Telegram account. The outer
forced-command wrapper must validate its fixed command, encode the resulting
argument vector as one JSON line on stdin, and invoke the helper. The helper
validates the request again and calls the package control API directly; it does
not accept environment overrides or arbitrary executable paths.

Each helper process handles exactly one newline-terminated JSON request and
returns after that first complete line; it does not wait for stdin EOF. Extra
bytes present in the same read are rejected, but bytes delivered after the
helper has returned are not guaranteed to be detected or consumed. They are
never executed as a second operation because the helper is one-shot. The outer
wrapper must send exactly one JSON line per helper invocation and must not rely
on late extra input being rejected.

The sudoers rule is scoped to the single helper (replace the virtual-environment
prefix with the installation's absolute path and validate the result with
`visudo -cf`):

```text
kiber-control ALL=(tg-media) NOPASSWD: <venv>/bin/kiber-analyst-telegram-control-worker ""
```

The SSH account receives no general shell or database permissions. Keep the
existing fixed broker/worker helper rules separate.

Transfer commands name the destination project explicitly:

```text
transfer telegram:-10012345:topic:17 sample-project
transfer-status telegram:-10012345:topic:17 sample-project
```

The export endpoint verifies Telegram-side access by using the logged-in CLI
identity. Project grants are enforced later by the broker for source
registration, ingest, ASR, embeddings, retry, search and status. Export does
not register or ingest a source. Do not expose control output as proof that a
source has been added to a project.

## Legacy configuration and topic 2049

The earlier topic-only configuration shape containing only
`allowed_topic_ids`, `min_free_bytes` and `storage_limit_bytes` is not the v0.3
configuration schema. The package rejects it as `EXPORT_CONFIG_UNSUPPORTED`
before a Telegram export or transfer attempt; it must be replaced with the
current exporter/publisher pair. The old per-topic list is not a substitute for
the current storage, mount and publisher integrity checks. Preserve existing
export files while migrating configuration and verify `status` and `budget`
before retrying a transfer.

The public code does not configure OpenSSH, systemd, service ownership, or the
site's distinct-UID transfer helper. Installing a new package does not update an
already-installed forced-command wrapper or its environment.
