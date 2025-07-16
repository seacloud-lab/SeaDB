import time
import pytest
import requests
from db import ClearAll, StartAll, WaitLeader, DB, ForEachDB, GetDB


@pytest.mark.finished
def test_ignore_MsgApp():
    try:
        ClearAll()
        StartAll()
        leaderDB = WaitLeader()

        followerID = (leaderDB.id + 1) % 3 + 1

        followerDB = GetDB(followerID)

        followerDB.activeFailpoints(
            [
                {
                    "name": "github.com/seafileltd/dtable-db/cluster/replica/ignore_MsgApp",
                    "enable": True,
                    "expr": 'return("ok")',
                }
            ]
        )
        kv = {"k1": "v1", "k2": "v2", "k3": "v3"}
        leaderDB.setKeys(kv)

        def check(db: DB):
            if db.id == followerID:
                return
            else:
                data = db.getKeys(list(kv.keys()))
                assert data == kv

        ForEachDB(check)

        followerDB.activeFailpoints(
            [
                {
                    "name": "github.com/seafileltd/dtable-db/cluster/replica/ignore_MsgApp",
                    "enable": False,
                    "expr": 'return("ok")',
                }
            ]
        )
        data = followerDB.getKeys(list(kv.keys()))
        assert data == kv
    finally:
        ClearAll()
