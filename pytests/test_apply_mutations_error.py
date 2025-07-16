import operator
import time
import pytest
import requests
from db import ClearAll, StartAll, WaitLeader, DB, ForEachDB, GetDB


@pytest.mark.finished
def test_apply_mutations_error():
    try:
        ClearAll()
        StartAll()
        leaderDB = WaitLeader()

        def activeFailpoint(db: DB):
            db.activeFailpoints(
                [
                    {
                        "name": "github.com/seafileltd/dtable-db/cluster/replica/apply_mutations_error",
                        "enable": True,
                        "expr": '3*return("ok")',
                    }
                ]
            )

        ForEachDB(activeFailpoint)
        kvs = [
            {
                "V1K1": "v1v1",
                "V1K2": "v1v2",
                "V1K3": "v1v3",
            },
            {
                "V2K1": "v2v1",
                "V2K2": "v2v2",
                "V2K3": "v2v3",
            },
            {
                "V3K1": "v3v1",
                "V3K2": "v3v2",
                "V3K3": "v3v3",
            },
        ]

        for kv in kvs:
            try:
                leaderDB.setKeys(kv)
            except Exception as e:
                assert isinstance(e, requests.exceptions.ConnectionError)
                keepAllAlive()
                leaderDB = WaitLeader()

        for kv in kvs:

            def check(db: DB):
                data = db.getKeys(list(kv.keys()))
                assert operator.eq(kv, data)

            ForEachDB(check)

    finally:
        ClearAll()


def keepAllAlive():
    def start(db: DB):
        db.start(
            [
                'github.com/seafileltd/dtable-db/cluster/replica/apply_mutations_error=2*return("ok")'
            ]
        )

    ForEachDB(start)
