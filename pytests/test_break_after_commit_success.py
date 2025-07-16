import time
import pytest
import requests
from db import StartAll, ClearAll, WaitLeader, ForEachDB, DB, StopAll, getLogDir
from utils import shell


@pytest.mark.finished
def test_break_after_commit_success():
    try:
        ClearAll()
        StartAll()

        leaderDB = WaitLeader()

        leaderDB.activeFailpoints(
            [
                {
                    "name": "github.com/seafileltd/dtable-db/cluster/replica/break_after_commit_success",
                    "expr": 'return("ok")',
                    "enable": True,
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
        except Exception as e:
            assert isinstance(e, requests.exceptions.ConnectionError)

        StopAll()

        StartAll()
        WaitLeader()

        keys = ["k1", "k2", "k3"]

        def alive(db: DB):
            if db.alive() == False:
                shell(f"cat {getLogDir(db.id)}/db.log", wait=True)

        ForEachDB(alive)

        def check(db: DB):
            kv = db.getKeys(keys)
            assert kv["k1"] == "v1"
            assert kv["k2"] == "v2"
            assert kv["k3"] == "v3"

        ForEachDB(check)

    finally:
        ClearAll()
