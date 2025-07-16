import pytest
import requests
from db import StartAll, ClearAll, WaitLeader, ForEachDB, DB


@pytest.mark.finished
def test_fail_to_append():
    try:
        ClearAll()
        StartAll()

        leaderDB = WaitLeader()

        # active failpoint in leader
        leaderDB.activeFailpoints(
            [
                {
                    "name": "github.com/seafileltd/dtable-db/cluster/replica/failed_to_append",
                    "enable": True,
                    "expr": 'return("ok")',
                }
            ]
        )

        try:
            # for this failpoint, leader will crash.
            leaderDB.setKeys(
                {
                    "k1": "v1",
                    "k2": "v2",
                    "k3": "v3",
                }
            )
        except Exception as e:
            assert isinstance(e, requests.exceptions.ConnectionError)

        # restart db
        leaderDB.start()

        WaitLeader()

        keys = ["k1", "k2", "k3"]

        def check(db: DB):
            kv = db.getKeys(keys)
            assert len(kv) is 0

        ForEachDB(check)

    finally:
        ClearAll()
