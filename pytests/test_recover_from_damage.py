import time
import pytest

from db import ClearAll, StartAll, WaitLeader, DB, ForEachDB, StopAll, GetDB
from utils import shell


@pytest.mark.finished
def test_recover_from_damage():
    try:
        ClearAll()
        StartAll()
        leaderDB = WaitLeader()

        leaderDB.setKeys(
            {
                "k1": "v1",
                "k2": "v2",
                "k3": "v3",
            }
        )

        leaderDB.stop()

        assert leaderDB.alive() == False
        # delete one data
        leaderDB.clearData(includeLog=False)

        followerID = (leaderDB.id + 1) % 3 + 1

        followerDB = GetDB(followerID)

        newLeader: DB

        while True:
            newId = followerDB.getLeader()
            if newId == leaderDB.id:
                print("new id not change")
                time.sleep(1)
                continue
            if newId != 0:
                newLeader = GetDB(newId)
                break
            else:
                time.sleep(1)

        newLeader.removeNode(leaderDB.id)
        time.sleep(1)
        newLeader.addNode(leaderDB.id, leaderDB.getGrpcAddr())

        leaderDB.start()
        time.sleep(1)
        WaitLeader()

        keys = ["k1", "k2", "k3"]

        def check(db: DB):
            kv = db.getKeys(keys)
            assert kv["k1"] == "v1"
            assert kv["k2"] == "v2"
            assert kv["k3"] == "v3"

        ForEachDB(check)

    finally:
        # ClearAll()
        pass
