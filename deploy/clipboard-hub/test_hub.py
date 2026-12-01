import os
import unittest
from unittest.mock import patch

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
