import io
import os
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

    def test_staging_remains_pending(self):
        self.assertEqual(self.deliver("relay_stored"), ("relay_stored", 700))

    def test_verified_receipt_completes(self):
        self.assertEqual(self.deliver("remote_received")[0], "remote_received")

    def test_local_write_is_not_recipient_confirmation(self):
        self.assertEqual(self.deliver("local_written"), ("local_written", 105))

    def test_lost_operation_after_restart_can_retry(self):
        with patch.object(hub, "api", side_effect=hub.APIError(404, "not_found")):
            hub.deliver(self.db, ("clip", "receiver", 0, "old-op"), 100)
        self.assertEqual(self.db.execute("SELECT attempt,operation,state FROM jobs").fetchone(),
                         (1, None, "retry"))
