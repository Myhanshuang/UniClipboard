#!/usr/bin/env python3
"""Forward received Unic history through an unmodified daemon's local API."""
import hashlib
import http.client
import json
import logging
import os
from pathlib import Path
import socket
import sqlite3
import time
from urllib.parse import urlencode, quote

HOME = Path(os.environ["UNIC_HOME"])
SOCKET = os.environ.get("UNIC_SOCK", str(HOME / "unic.sock"))
RETENTION = int(os.environ.get("HUB_RETENTION_DAYS", "7")) * 86400
DEDUP = os.environ.get("HUB_HISTORY_DEDUP", "0") == "1"


class UnixHTTP(http.client.HTTPConnection):
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(self.timeout)
        self.sock.connect(SOCKET)


class APIError(Exception):
    def __init__(self, status, reason):
        self.status = status
        super().__init__(f"API {status}: {reason}")


def api(path, data=None, method=None):
    conn = UnixHTTP("unic", timeout=25)
    try:
        conn.request(method or ("GET" if data is None else "POST"), "/v1/" + path,
                     body=None if data is None else json.dumps(data),
                     headers={"Content-Type": "application/json"})
        response = conn.getresponse()
        result = json.loads(response.read() or b"{}")
        if response.status >= 400:
            raise APIError(response.status, result.get("reason", "unknown"))
        return result
    finally:
        conn.close()


def catalog(db, now):
    watermark = db.execute("SELECT coalesce(max(created),0) FROM items").fetchone()[0]
    query = {"origin": "remote_device", "from": max(watermark - 1000, (now - RETENTION)*1000),
             "limit": 100}
    while True:
        page = api("history?" + urlencode(query))
        for item in page.get("items") or []:
            if item["origin"] == "remote_device" and item.get("device_id"):
                db.execute("INSERT OR IGNORE INTO items VALUES(?,?,?)",
                           (item["id"], item["device_id"], item["created_at_ms"]))
        if not page.get("next_cursor"):
            break
        query["cursor"] = page["next_cursor"]


def fingerprint(item):
    """Hash each representation with its type and file name, without buffering files."""
    parts = []
    for index, part in enumerate(item["parts"]):
        conn = UnixHTTP("unic", timeout=25)
        try:
            conn.request("GET", f"/v1/history/{item['id']}/content?part={index}")
            response = conn.getresponse()
            if response.status != 200:
                raise APIError(response.status, "content unavailable")
            digest = hashlib.sha256()
            size = 0
            while chunk := response.read(256 * 1024):
                size += len(chunk)
                digest.update(chunk)
            if size != part["size"]:
                raise OSError("incomplete history content")
            parts.append([part["kind"], part.get("mime"), response.getheader("Content-Disposition"),
                          size, digest.hexdigest()])
        finally:
            conn.close()
    return hashlib.sha256(json.dumps([item["kind"], parts]).encode()).hexdigest()


def compact_history(db, now):
    page = api("history?limit=200")
    revision = page["revision"]
    if db.execute("SELECT 1 FROM compact_revision WHERE revision=?", (revision,)).fetchone():
        return
    records = []
    while True:
        records.extend(page.get("items") or [])
        if not page.get("next_cursor"):
            break
        page = api("history?" + urlencode({"limit": 200, "cursor": page["next_cursor"]}))
        if page["revision"] != revision:
            return

    # The list is newest first. Fan-out submissions can create explicit records:
    # a retry of yesterday's delivery must never promote it above today's copy.
    records.sort(key=lambda row: row["origin"] == "explicit")
    live_ids = {item["id"] for item in records}
    with db:
        stale = [(ident,) for ident, in db.execute("SELECT id FROM fingerprints") if ident not in live_ids]
        db.executemany("DELETE FROM fingerprints WHERE id=?", stale)
    keep = {}
    for item in records:
        if (not item["parts"] or item["kind"] == "directory_reference"
                or not all(part["available"] for part in item["parts"])):
            continue
        ident = item["id"]
        row = db.execute("SELECT digest FROM fingerprints WHERE id=?", (ident,)).fetchone()
        digest = row[0] if row else fingerprint(item)
        if not row:
            with db:
                db.execute("INSERT INTO fingerprints VALUES(?,?)", (ident, digest))
        key = (digest, item["expires_at_ms"])
        if key not in keep:
            keep[key] = item
            continue
        newest = keep[key]
        tags = sorted(set(item.get("tags") or []) | set(newest.get("tags") or []))
        if tags != sorted(newest.get("tags") or []):
            newest = api("history/" + newest["id"], {"tags": tags, "revision": newest["revision"]},
                         method="PATCH")
            keep[key] = newest
        with db:
            # Commit the event and its replacement before deleting the payload.
            if item["origin"] == "remote_device" and item["created_at_ms"] >= (now-RETENTION)*1000:
                db.execute("INSERT OR IGNORE INTO items VALUES(?,?,?)",
                           (ident, item["device_id"], item["created_at_ms"]))
            db.execute("UPDATE payloads SET current=? WHERE current=?", (newest["id"], ident))
            db.execute("INSERT OR REPLACE INTO payloads SELECT id,? FROM items WHERE id=?",
                       (newest["id"], ident))
        api(f"history/{ident}?revision={item['revision']}", method="DELETE")
        with db:
            db.execute("DELETE FROM fingerprints WHERE id=?", (ident,))
    with db:
        db.execute("DELETE FROM compact_revision")
        db.execute("INSERT INTO compact_revision VALUES(?)", (revision,))


def target_enabled(peer):
    return any(b.get("state") == "authorized" and b.get("sync_enabled")
               for b in peer.get("bindings", []))


def deliver(db, job, now):
    item, peer, attempt, operation = job
    key = (item, peer)
    if not operation:
        request = hashlib.sha256(f"{item}/{peer}/{attempt}".encode()).hexdigest()
        alias = db.execute("SELECT current FROM payloads WHERE event=?", (item,)).fetchone()
        result = api("submissions", {"request_id": request, "history_id": alias[0] if alias else item,
                                     "device_ids": [peer], "async": True})
        operation = result.get("operation_id")
        if not operation and result.get("phase") in ("processing", "accepted", "pending"):
            return
        if operation:
            db.execute("UPDATE jobs SET operation=? WHERE item=? AND peer=?", (operation, *key))
    stale_route = False
    if operation:
        try:
            result = api("operations/" + quote(operation, safe=""))
        except APIError as error:
            if error.status not in (404, 410):
                raise
            result = {}
        target = next((t for t in result.get("targets", [])
                       if (t.get("target_id") or t.get("peer_id")) == peer), {})
        receipt = target.get("receipt_stage")
        if (target.get("state") in ("sent", "discarded")
                and receipt in ("remote_received", "remote_discarded")):
            db.execute("UPDATE jobs SET state=? WHERE item=? AND peer=?", (receipt, *key))
            return
        if result and result.get("phase") not in ("failed", "completed", "succeeded"):
            return
        if (receipt == "local_written" and target.get("transport_route") == "p2p"
                and (target.get("error") or {}).get("code") == "timeout"):
            # The sender wrote the body but the session stopped answering.
            # Probe only this peer so Unic can retire the stale session.
            try:
                status = api("devices/refresh", {"device_id": peer})
                info = next((p for p in status.get("peers") or [] if p["id"] == peer), {})
                stale_route = not info.get("connected") and any(
                    b.get("relay_route_ready") for b in info.get("bindings", []))
            except (OSError, http.client.HTTPException, APIError) as error:
                logging.warning("device refresh: %s", type(error).__name__)
    else:
        receipt = None
    delay = 600 if receipt == "relay_stored" else min(300, 5 * 2**min(attempt, 6))
    if stale_route:
        delay = 0
    db.execute("UPDATE jobs SET attempt=attempt+1,operation=NULL,due=?,state=? WHERE item=? AND peer=?",
               (now+delay, receipt or "retry", *key))


def tick(db):
    now = int(time.time())
    peers = {p["id"]: p for p in api("status").get("peers") or [] if target_enabled(p)}
    with db:
        db.execute("DELETE FROM items WHERE created < ?", ((now-RETENTION)*1000,))
        catalog(db, now)
        for peer in peers:
            db.execute("""INSERT OR IGNORE INTO jobs(item,peer)
                       SELECT id,? FROM items WHERE source != ?""", (peer, peer))
        # Keep the outstanding head until its receipt, even if newer copies arrive.
        # Terminal rows are retained so cataloguing cannot resurrect evicted jobs.
        db.execute("""WITH ranked AS (
            SELECT item,peer,row_number() OVER (PARTITION BY peer
                ORDER BY (h.item IS NOT NULL) DESC,created DESC,j.item DESC) AS pos
            FROM jobs j JOIN items ON id=j.item LEFT JOIN heads h USING(peer,item)
            WHERE state NOT IN ('remote_received','remote_discarded','user_confirmed','superseded')
        ) UPDATE jobs SET state='superseded' WHERE (item,peer) IN
            (SELECT item,peer FROM ranked WHERE pos>20)""")
    if DEDUP:
        try:
            compact_history(db, now)
        except (OSError, http.client.HTTPException, APIError) as error:
            logging.warning("history compaction: %s", type(error).__name__)
    for peer, info in peers.items():
        online = info.get("connected", False)
        relay = any(b.get("relay_route_ready") for b in info.get("bindings", []))
        previous = db.execute("SELECT online FROM peer_presence WHERE peer=?", (peer,)).fetchone()
        reconnected = previous == (0,) and online
        if previous != (int(online),):
            with db:
                db.execute("INSERT OR REPLACE INTO peer_presence VALUES(?,?)", (peer, int(online)))
        if not online and not relay:
            continue
        rows = db.execute("""SELECT item,peer,attempt,operation,due,state FROM jobs JOIN items ON id=item
                LEFT JOIN heads h USING(peer,item)
                WHERE peer=? AND state NOT IN ('remote_received','remote_discarded','user_confirmed','superseded')
                ORDER BY (h.item IS NOT NULL) DESC,created,item LIMIT 1""", (peer,)).fetchall()
        for *job, due, state in rows:
            if due > now and not (state == "relay_stored" and reconnected):
                continue
            with db:
                db.execute("INSERT OR REPLACE INTO heads(peer,item) VALUES(?,?)", (peer, job[0]))
            try:
                with db:
                    deliver(db, job, now)
            except APIError as error:
                logging.warning("delivery: %s", error)
                with db:
                    db.execute("UPDATE jobs SET due=?,attempt=attempt+1 WHERE item=? AND peer=?",
                               (now+60, job[0], peer))


def open_queue(path):
    db = sqlite3.connect(path)
    db.executescript("""
      PRAGMA journal_mode=WAL;
      PRAGMA foreign_keys=ON;
      CREATE TABLE IF NOT EXISTS items(id TEXT PRIMARY KEY,source TEXT NOT NULL,created INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS heads(peer TEXT PRIMARY KEY,item TEXT REFERENCES items(id) ON DELETE CASCADE);
      CREATE TABLE IF NOT EXISTS peer_presence(peer TEXT PRIMARY KEY,online INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS fingerprints(id TEXT PRIMARY KEY,digest TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS compact_revision(revision INTEGER PRIMARY KEY);
      CREATE TABLE IF NOT EXISTS payloads(event TEXT PRIMARY KEY REFERENCES items(id) ON DELETE CASCADE,current TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS jobs(item TEXT REFERENCES items(id) ON DELETE CASCADE,
        peer TEXT,attempt INTEGER DEFAULT 0,operation TEXT,due INTEGER DEFAULT 0,
        state TEXT DEFAULT 'pending',PRIMARY KEY(item,peer));
    """)
    return db


def main():
    os.umask(0o077)
    if RETENTION <= 0:
        raise ValueError("HUB_RETENTION_DAYS must be positive")
    db = open_queue(HOME / "hub.sqlite")
    while True:
        try:
            tick(db)
        except (OSError, http.client.HTTPException, APIError) as error:
            logging.warning("hub tick: %s", type(error).__name__)
        time.sleep(2)


if __name__ == "__main__":
    main()
