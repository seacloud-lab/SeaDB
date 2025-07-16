import time
import pytest
import requests
from db import ClearAll, StartAll, WaitLeader, DB, ForEachDB


@pytest.mark.finished
def test_write_wal_error():
    try:
        ClearAll()
        StartAll()
        leaderDB = WaitLeader()
        leaderDB.activeFailpoints(
            [
                {
                    "name": "github.com/seafileltd/dtable-db/cluster/replica/write_wal_error",
                    "enable": True,
                    "expr": 'return("ok")',
                }
            ]
        )
        try:
            leaderDB.setKeys(
                {
                    "k1": "v1",
                    "k2": "v2",
                    "k3": "v3",
                }
            )
        except:
            pass

        leaderDB.start()

        WaitLeader()

        keys = ["k1", "k2", "k3"]

        def check(db: DB):
            kv = db.getKeys(keys)
            assert kv["k1"] == "v1"
            assert kv["k2"] == "v2"
            assert kv["k3"] == "v3"

        ForEachDB(check)
    finally:
        ClearAll()
