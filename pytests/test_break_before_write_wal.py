import pytest
import requests
from db import ClearAll, StartAll, WaitLeader, DB, ForEachDB


@pytest.mark.finished
def test_break_before_write_wal():
    try:
        ClearAll()
        StartAll()
        leaderDB = WaitLeader()

        def acviteFollower(db: DB):
            if leaderDB.id == db.id:
                return
            db.activeFailpoints(
                [
                    {
                        "name": "github.com/seafileltd/dtable-db/cluster/replica/break_before_write_wal",
                        "enable": True,
                        "expr": 'return("ok")',
                    }
                ]
            )

        ForEachDB(acviteFollower)

        try:
            leaderDB.setKeys(
                {
                    "k1": "v1",
                    "k2": "v2",
                    "k3": "v3",
                }
            )
        except Exception as e:
            assert isinstance(e, requests.exceptions.ConnectionError)

        # restart all nodes
        StartAll()
        newLeader = WaitLeader()

        keys = ["k1", "k2", "k3"]

        if newLeader.id == leaderDB.id:
            # leader don't change, the txn should commit success
            def checkCommitSuccess(db: DB):
                kv = db.getKeys(keys)
                assert kv["k1"] == "v1"
                assert kv["k2"] == "v2"
                assert kv["k3"] == "v3"

            ForEachDB(checkCommitSuccess)
        else:
            # leader has changed, the txn should be droped
            def checkNone(db: DB):
                kv = db.getKeys(keys)
                assert len(kv) == 0

            ForEachDB(checkNone)
    finally:
        ClearAll()
