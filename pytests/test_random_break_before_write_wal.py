import pytest
import requests
from db import StartAll, ClearAll, WaitLeader, ForEachDB, DB, GetDB


@pytest.mark.finished
def test_random_break_before_write_wal():
    try:
        ClearAll()
        StartAll()

        leaderDB = WaitLeader()
        leaderDB.activeFailpoints(
            [
                {
                    "name": "github.com/seafileltd/dtable-db/cluster/replica/random_break_before_write_wal",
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

        leaderDB.waitClose()

        leaderDB.start()

        WaitLeader()

        keys = ["k1", "k2", "k3"]

        kv1 = GetDB(1).getKeys(keys)
        kv2 = GetDB(2).getKeys(keys)
        kv3 = GetDB(3).getKeys(keys)

        assert len(kv1) == len(kv2) and len(kv2) == len(kv3)

        if len(kv1) > 0:
            print("txn commit success")
            assert kv1["k1"] == kv2["k1"] and kv2["k1"] == kv3["k1"]
            assert kv1["k2"] == kv2["k2"] and kv2["k2"] == kv3["k2"]
            assert kv1["k3"] == kv2["k3"] and kv2["k3"] == kv3["k3"]
        else:
            print("txn has been droped")
    finally:
        ClearAll()
