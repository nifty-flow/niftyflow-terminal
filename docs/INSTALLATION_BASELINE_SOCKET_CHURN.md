# Installation baseline rejection: 19 October 2026

Read-only inspection of the retained `d1fb33e4ca835cd5679303293e233fa9789a1e98`
attempt found `FAILED_STAGING`, approval unused and no cutover journal/service
changes from that attempt. `prevalidate_installation` compared the entire fresh
baseline dictionary with the dictionary captured before staging. The only unequal
field was **`collector_sockets`**:

| Removed socket inodes | Newly observed socket inodes |
| --- | --- |
| 3253475 | 3273185 |
| 3253476 | 3274021 |
| 3253477 | 3274022 |
| 3267856 | 3276176 |

The other six entries were unchanged (one inode appears twice because two file
descriptors reference it). Collector PID 253472/start 192582149 and terminal PID
253475/start 192582159, both `bb602936` release directories, all five service
active/enabled states, singleton holder 253472, unit hashes, retained journal
hashes and rollback-resume policy were identical. Fresh singleton identity,
process/source/interpreter, IPC listener and Dhan socket-owner checks passed.
There were no health counters or market timestamps in this baseline difference.

This is a false rejection: live socket inventories change as connections open
and close; their exact inode list is shutdown evidence, not an installation
invariant. The retained inventory cannot establish which already-closed socket
was an upstream connection versus an accepted IPC connection. No such attribution
is required or invented by this correction.

`compare_installation_baseline` excludes only this runtime inventory. Every other
field remains strict, including PIDs/start times: changed reviewed owners require
a fresh baseline/approval rather than being silently accepted. Genuine changes
now name the exact field paths. `installation_baseline` still performs all fresh
ownership/configuration/lock checks **before** comparison. Immediately before
service changes, verified current socket evidence replaces the earlier inventory
on the transaction service object; post-stop inherited-socket checks therefore
use current evidence. The original ticket/failed-attempt evidence is preserved.

Tests use a small sanitized metadata fixture from this production comparison;
paths/journal references are replaced and no credentials or market rows exist.
They cover exact prevalidation reproduction, current shutdown-evidence refresh,
specific invariant differences and fresh unknown-listener rejection. Market-hours
warning/nonce approval, writer drain, immutable packaging, strict live acceptance,
single collector and non-resumption of the broken collector are unchanged.

Retry from the clean committed correction checkout with `bash deploy.sh`. The
existing failed-staging retry creates a separate attempt and preserves old
directories/journals. Staging and validation precede a new revision-specific
single-use approval; during trading the displayed approval ends `INTERRUPT-LIVE`.
No production state, staging, services or data were modified during this fix.
