import time
import pytest
import requests
from db import ClearAll, StartAll, WaitLeader, DB, ForEachDB, GetDB


@pytest.mark.finished
def test_delay_write_wal():
    try:
        ClearAll()
        StartAll()
        leaderDB = WaitLeader()

        followerID = (leaderDB.id + 1) % 3 + 1

        followerDB = GetDB(followerID)

        followerDB.activeFailpoints(
            [
                {
                    "name": "github.com/seafileltd/dtable-db/cluster/replica/delay_write_wal",
                    "enable": True,
                    "expr": 'return("ok")',
                }
            ]
        )
        kv = {"k1": "v1", "k2": "v2", "k3": "v3"}
        leaderDB.setKeys(kv)

        def check(db: DB):
            data = db.getKeys(list(kv.keys()))
            assert data == kv

        ForEachDB(check)

    finally:
        ClearAll()
