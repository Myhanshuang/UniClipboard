# Unic clipboard hub

A trusted, headless Unic device receives history from stock clients and explicitly sends received entries to its other authorized peers. Only the hub needs this directory. The optional Hyper Relay is an independent service with its own identity, configuration, storage and lifetime. It receives ciphertext; the hub can read clipboard content.

## Installation

Install matching upstream Linux binaries as /srv/unic-hub/bin/unic and unicd, copy hub.py into /srv/unic-hub, create a system user and group named unic-hub, and create /var/lib/unic-hub/profile owned by that user with mode 0700. Initialize the profile before starting the daemon:

    sudo -u unic-hub env HOME=/var/lib/unic-hub UNIC_HOME=/var/lib/unic-hub/profile /srv/unic-hub/bin/unic init --name Huawei

Install both .service files in /etc/systemd/system. After daemon-reload, enable and start unic-hub-node. For administration run unic with UNIC_HOME=/var/lib/unic-hub/profile as the service user. Enable sync with 'unic config set sync.enabled true'. Set sync.introductions to false to suppress recommendations to pair spokes with each other. Enable and start unic-hub-forward. The forwarding service uses Python 3 and SQLite from the standard library. The upstream Unix socket stays private.

### Huawei retention settings

Run from this directory after starting the hub node to apply the Huawei deployment's 30-day replay window, enable history deduplication and disable automatic history cleanup on the hub:

    sudo -u unic-hub env HOME=/var/lib/unic-hub UNIC_HOME=/var/lib/unic-hub/profile /srv/unic-hub/bin/unic config set history.auto_cleanup false
    sudo install -Dm644 unic-hub-forward.service.d/30-retention.conf /etc/systemd/system/unic-hub-forward.service.d/30-retention.conf
    sudo systemctl daemon-reload
    sudo systemctl restart unic-hub-forward

## Pairing and relay

Run 'unic device add' on the hub, enter its one-time code on the client, compare fingerprints and approve on both devices. Repeat once for each client. Existing client-to-client pairings are independent. After confirming delivery through the hub, pause their direct bindings to avoid receiving the same item via two routes.

For optional encrypted staging, set sync.relay.url and sync.relay.enabled on the hub and its clients. Configure the instance key separately on each client. On the hub the node unit can read UNIC_RELAY_ACCESS_KEY from a root-only /etc/unic-hub-relay.env. Bring both peers online once to exchange relay profiles. Direct sync works without the relay. A suspended iPhone still needs the app or an active keyboard to consume pending content.

## Storage and delivery

The daemon owns the content and its normal history and file-cache policies. The hub SQLite database contains item and device identifiers and delivery states only. The default fan-out window is seven days (HUB_RETENTION_DAYS); an approved new peer can receive retained entries from this window. Configure upstream history and file-cache limits for the desired backlog. Expired, evicted or manually deleted source content cannot be replayed.

Set `HUB_HISTORY_DEDUP=1` on the forwarding service to compact existing and incoming hub history. The default is off. The worker keeps the newest copy, merges tags, and compares ordered formats, file names and exact bytes. It skips unavailable content and live directory references, and preserves distinct expiry times. Fan-out submissions do not promote old content. Each receive event still has its own delivery jobs and can replay from the retained copy. Switching the setting off stops further compaction. Restart the forwarding service after changing it. Compaction deletes redundant native history rows; back up the hub profile before first enabling it.

The worker scans remote-device history, excludes the original sender and ignores explicit forwards. It submits each delivery to one peer by history ID. A recorded request ID is derived from item, destination and retry number. The worker resumes outstanding operations after restart and retries failed attempts with backoff. Source history and unfinished jobs survive relay restarts. Only a verified remote receipt ends normal retries. A receiver discard is recorded separately. A relay storage receipt schedules a retry after ten minutes or on reconnect. Multiple deliveries are possible if a remote acknowledgement is lost; this is at-least-once delivery while both content and queue are retained. Relays, OS background policies and client settings still affect latency.

    systemctl status unic-hub-node unic-hub-forward
    sqlite3 /var/lib/unic-hub/profile/hub.sqlite 'SELECT state,count(*) FROM jobs GROUP BY state'
    python3 -m unittest discover -s deploy/clipboard-hub

Keep the profile, inbox, stored history and queue together when backing up; stop the two hub services for a consistent filesystem copy. Restarting or updating the independent relay does not require replacing the node's identity.
