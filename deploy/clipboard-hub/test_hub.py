import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

os.environ.setdefault("UNIC_HOME", "/nonexistent")
import hub


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.db = hub.open_queue(":memory:")
        self.addCleanup(self.db.close)
        self.db.execute("INSERT INTO items VALUES('clip','sender',1234)")
        self.db.execute("INSERT INTO jobs(item,peer) VALUES('clip','receiver')")

    def deliver(self, receipt):
        operation = {"phase": "completed", "targets": [
            {"target_id": "receiver", "state": "sent", "receipt_stage": receipt}]}
        with patch.object(hub, "api", side_effect=[{"operation_id": "op"}, operation]):
            hub.deliver(self.db, ("clip", "receiver", 0, None), 100)
        return self.db.execute("SELECT state,due FROM jobs").fetchone()

    def test_repeat_promotes_and_preserves_both_delivery_events(self):
        def record(ident, origin="remote_device"):
            return dict(id=ident, origin=origin, device_id="sender", revision=1,
                        expires_at_ms=0, created_at_ms=1234, tags=[], kind="text",
                        parts=[{"available": True}])
        records = [record("forward", "explicit"), record("again"), record("other"), record("clip")]
        records[-1]["tags"] = ["favorite"]
        def history(path, data=None, method=None):
            if method == "PATCH":
                records[1]["tags"] = data["tags"]
                return records[1]
            if method == "DELETE":
                records[:] = [r for r in records if r["id"] != path.split("/")[1].split("?")[0]]
                return {}
            return {"revision": 5, "items": records[:]}
        with patch.object(hub, "api", side_effect=history), patch.object(
                hub, "fingerprint", side_effect=lambda r: "B" if r["id"] == "other" else "A"):
            hub.compact_history(self.db, 2)
        self.assertEqual([r["id"] for r in records], ["again", "other"])
        self.assertEqual(records[0]["tags"], ["favorite"])
        self.db.execute("INSERT INTO items VALUES('again','sender',1235)")
        with patch.object(hub, "api", return_value={"phase": "pending"}) as submit:
            for event in ("clip", "again"):
                hub.deliver(self.db, (event, "receiver", 0, None), 2)
        inputs = [call.args[1] for call in submit.call_args_list]
        self.assertEqual([v["history_id"] for v in inputs], ["again", "again"])
        self.assertNotEqual(inputs[0]["request_id"], inputs[1]["request_id"])

    def test_fingerprint_checks_exact_bytes_format_and_filename(self):
        def digest(data, name="same.bin", mime="application/octet-stream"):
            response = Mock(status=200)
            response.read.side_effect = io.BytesIO(data).read
            response.getheader.return_value = f'attachment; filename="{name}"'
            conn = Mock()
            conn.getresponse.return_value = response
            item = {"kind": "files", "id": "clip", "parts": [
                {"kind": "file", "mime": mime, "size": len(data)}]}
            with patch.object(hub, "UnixHTTP", return_value=conn):
                return hub.fingerprint(item)
        first = digest(b"abc")
        self.assertEqual(first, digest(b"abc"))
        self.assertNotEqual(first, digest(b"abd"))
        self.assertNotEqual(first, digest(b"abc", name="different.bin"))
        self.assertNotEqual(first, digest(b"abc", mime="text/plain"))

    def test_confirmed_by_recipient_is_not_replayed(self):
        self.db.execute("UPDATE jobs SET state='user_confirmed'")
        peer = {"id": "receiver", "connected": True, "bindings": [
            {"state": "authorized", "sync_enabled": True}]}
        with patch.object(hub.time, "time", return_value=100), patch.object(hub, "catalog"), \
                patch.object(hub, "api", return_value={"peers": [peer]}), patch.object(hub, "deliver") as send:
            hub.tick(self.db)
            send.assert_not_called()

    def test_online_peer_does_not_reupload_staged_file_every_tick(self):
        self.db.execute("UPDATE jobs SET state='relay_stored',due=700")
        peer = {"id": "receiver", "connected": True, "bindings": [
            {"state": "authorized", "sync_enabled": True, "relay_route_ready": True}]}
        with patch.object(hub.time, "time", return_value=100), patch.object(hub, "catalog"), \
                patch.object(hub, "api", return_value={"peers": [peer]}), patch.object(hub, "deliver") as send:
            hub.tick(self.db)
            hub.tick(self.db)
            send.assert_not_called()
            peer["connected"] = False
            hub.tick(self.db)
            peer["connected"] = True
            hub.tick(self.db)
            send.assert_not_called()

    def test_latest_twenty_wait_for_head_across_new_arrivals(self):
        def add(n):
            self.db.execute("INSERT INTO items VALUES(?,?,?)", (str(n), "sender", 2000+n))
        for n in range(25):
            add(n)
        peer = {"id": "receiver", "connected": True, "bindings": [
            {"state": "authorized", "sync_enabled": True}]}
        with patch.object(hub.time, "time", return_value=100), patch.object(hub, "catalog"), \
                patch.object(hub, "api", return_value={"peers": [peer]}), patch.object(hub, "deliver") as send:
            hub.tick(self.db)
            self.assertEqual(send.call_args.args[1][0], "5")
            self.db.execute("UPDATE jobs SET state='relay_stored',due=700 WHERE item='5'")
            add(25)
            hub.tick(self.db)
            self.assertEqual(send.call_count, 1)
            self.assertEqual(self.db.execute("SELECT count(*) FROM jobs WHERE state!='superseded'").fetchone()[0], 20)
            self.db.execute("UPDATE jobs SET state='remote_received' WHERE item='5'")
            hub.tick(self.db)
            self.assertEqual(send.call_args.args[1][0], "7")

    def test_retries_change_operation_request_but_keep_wire_id(self):
        with patch.object(hub, "api", return_value={"phase": "pending"}) as api:
            hub.deliver(self.db, ("clip", "receiver", 0, None), 100)
            hub.deliver(self.db, ("clip", "receiver", 1, None), 110)
        first, second = [call.args[1]["request_id"] for call in api.call_args_list]
        ident = hub.transfer_id("clip", "receiver")
        self.assertEqual((first, second), (f"hub-{ident}-0", f"hub-{ident}-1"))

    def test_relay_ack_requires_accepted_post_and_matching_mailbox(self):
        ident = hub.transfer_id("clip", "receiver")
        uri = f"/v1/relay/mailboxes/recipient/transfers/{ident}/ack"
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "receipts.log"
            def entry(status, method):
                return json.dumps({"ts": 100, "status": status, "request": {"method": method, "uri": uri}})
            log.write_text(entry(401, "POST") + "\n" + entry(204, "DELETE") + "\n" + entry(204, "POST"))
            hub.ingest_relay_receipts(self.db, log, 120)
            self.assertFalse(hub.settle_relay_receipt(self.db, "clip", "receiver", "recipient"))
            log.rename(Path(directory) / "receipts-rotated.log")
            with (Path(directory) / "receipts-rotated.log").open("a") as stream:
                stream.write("\n")
            log.touch()
            hub.ingest_relay_receipts(self.db, log, 121)
        self.assertFalse(hub.settle_relay_receipt(self.db, "clip", "receiver", "wrong"))
        self.assertTrue(hub.settle_relay_receipt(self.db, "clip", "receiver", "recipient"))
        self.assertEqual(self.db.execute("SELECT state FROM jobs").fetchone()[0], "relay_acknowledged")

    def test_staging_remains_pending(self):
        self.assertEqual(self.deliver("relay_stored"), ("relay_stored", 700))

    def test_verified_receipt_completes(self):
        self.assertEqual(self.deliver("remote_received")[0], "remote_received")

    def test_local_write_is_not_recipient_confirmation(self):
        self.assertEqual(self.deliver("local_written"), ("local_written", 105))

    def test_p2p_receipt_timeout_probes_only_affected_peer(self):
        operation = {"phase": "completed", "targets": [{
            "target_id": "receiver", "state": "failed", "receipt_stage": "local_written",
            "transport_route": "p2p", "error": {"code": "timeout"}}]}
        for connected, due in ((False, 100), (True, 105)):
            status = {"peers": [{"id": "receiver", "connected": connected,
                                 "bindings": [{"relay_route_ready": True}]}]}
            with self.subTest(connected=connected), patch.object(hub, "api", side_effect=[operation, status]) as api:
                hub.deliver(self.db, ("clip", "receiver", 0, "op"), 100)
            self.assertEqual(api.call_args.args, ("devices/refresh", {"device_id": "receiver"}))
            self.assertEqual(self.db.execute("SELECT state,due FROM jobs").fetchone(), ("local_written", due))

    def test_lost_operation_after_restart_can_retry(self):
        for status in (404, 410):
            self.db.execute("UPDATE jobs SET attempt=0,operation='old-op',state='pending'")
            with self.subTest(status=status), patch.object(hub, "api", side_effect=hub.APIError(status, "gone")):
                hub.deliver(self.db, ("clip", "receiver", 0, "old-op"), 100)
                self.assertEqual(self.db.execute("SELECT attempt,operation,state FROM jobs").fetchone(),
                                 (1, None, "retry"))
