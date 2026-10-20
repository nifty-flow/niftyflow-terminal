# TLS attribution rejection, 19 October 2026

`no_dhan_socket_owner()` raised `Unattributed TLS socket; inactive recovery
refused` when **any** established/connecting remote-port-443 socket in the first
TCP-table snapshot was absent from a later process-FD scan. The two scans are
not atomic. This treated closing unrelated HTTPS connections as evidence of an
untracked collector and provided no endpoint/inode/PID diagnostics.

## Read-only evidence

The original failed attempt did not retain socket metadata. Its exact historical
socket cannot be recovered from that generic error, and is not asserted here.
Read-only sampling reproduced the same rejection condition on this connection:

| Field | Observed value |
| --- | --- |
| Local | 10.0.0.126:49286 |
| Remote | 129.148.134.53:443 |
| Inode | 3288459 |
| TCP state | ESTABLISHED (`01`) |
| Initially owning PID | 1410 |
| Executable | /snap/oracle-cloud-agent/94/plugins/gomon/gomon |
| Cgroup | /system.slice/snap.oracle-cloud-agent.oracle-cloud-agent.service |
| Unit | snap.oracle-cloud-agent.oracle-cloud-agent.service |

One sample identified the Oracle monitoring plugin. A later TCP-table snapshot
still contained the same socket but the following FD scan no longer found an
owner. The subsequent `ss` observation no longer contained that inode/connection.
This is positively observed close/scan-race evidence, not an inference that every
unattributed socket is benign. It was neither the collector, terminal nor SSH.
Other observed unrelated TLS belonged to PID 799 `/usr/sbin/tailscaled` in
`tailscaled.service`. The two collector TLS sockets belonged to PID 253472 in
`dhan-unified-collector.service`; terminal PID 253475 remained unchanged.

## Focused correction

The existing controller now records local/remote endpoint, TCP state, inode and
owner metadata; resamples a maximum of three times; and evaluates only sockets
still present. An already-closed socket is not an active acquisition owner.
New sockets appearing during inspection also require attribution. There is no
IP allowlist and no general exemption for port 443, Python or native binaries.

The independently verified service PIDs remain allowed. A connection to a
resolved Dhan endpoint with another owner is rejected regardless of executable.
Known Dhan/NIFTY process intent is also rejected outside the approved owner.
Generic interpreters/clients and unknown native executables require positive
non-acquisition evidence; they are not presumed harmless merely because their
destination is absent from today's Dhan DNS response. Persistent unattributed
connections and missing critical inspection/DNS permissions fail with actionable
endpoint/inode/PID/executable/cgroup/unit diagnostics, explicitly stating the
uncertainty. No process arguments, authenticated URLs or environment values are
returned or logged.

Positive non-acquisition identities for the observed platform traffic require
the exact tailscaled executable/unit pair, or the versioned Oracle gomon
executable/cloud-agent unit pair, plus a root-owned executable that is not group/
world writable. A Dhan destination or acquisition hint still overrides these
identities. An unrelated TLS socket is not rejected just because its application
request cannot be identified. Unknown acquisition-capable processes remain blocked.

The sanitized fixture retains the observed ownership/close-race transitions.
Tests cover native platform traffic, real Dhan destinations, unknown owners,
missing inspection permissions, changed unit/executable identity and argument
redaction, alongside all existing lock, writer-drain, approval and rollback tests.
The corrected audit also passed read-only production ownership verification.

No production staging, services, data, credentials or transaction journals were
changed. The original lock and known-broken-collector rollback prohibition remain.
From the clean committed fix checkout, retry **`bash deploy.sh`**; the same
staging/validation and fresh market-hours `INTERRUPT-LIVE` approval apply. A
genuine conflict requires review of the reported owner; do not kill arbitrary
processes or remove journals to force acceptance.
