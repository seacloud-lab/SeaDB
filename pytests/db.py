#!/usr/bin/env python3
# coding: UTF-8


import configparser
import os
import shutil

import time
import requests
from utils import shell


from os.path import join, exists, abspath

TOPDIR = abspath(join(os.getcwd()))
CONFIGPATH = join(TOPDIR, "temp", "config")
DATADIR = join(TOPDIR, "temp", "data")
EXEPATH = join(TOPDIR, "storage", "rkv", "debug", "debug")
LOGDIR = join(TOPDIR, "temp", "log")


def getLogDir(id) -> str:
    return join(LOGDIR, f"node{id}")


def getConfigPath(id) -> str:
    return join(CONFIGPATH, f"node{id}.conf")


def getDataPath(id) -> str:
    return join(DATADIR, f"node{id}", "data")


def getWalPath(id) -> str:
    return join(DATADIR, f"node{id}", "wal")


def generateConfig(id):
    config = configparser.ConfigParser()
    config["general"] = {
        "log_dir": getLogDir(id),
        "log_level": "debug",
    }
    config["storage"] = {
        "data_dir": getDataPath(id),
    }
    config["raft"] = {
        "port": f"808{id}",
        "snapshot_after_entries": 10000,
        "peers": '"127.0.0.1:8081;127.0.0.1:8082;127.0.0.1:8083"',
        "my_id": f"{id}",
        "wal_dir": getWalPath(id),
        "http_port": f"809{id}",
        "read_after_write": "true",
    }

    with open(getConfigPath(id), "w") as cfg:
        config.write(cfg)


class DB(object):
    def __init__(self, id, configPath: str):
        self.configPath = configPath
        self.appPath = EXEPATH
        self.id = id
        generateConfig(id=id)

    def start(self, envs=[]):
        envDict = dict(os.environ)

        if hasattr(self, "process"):
            self.stop()

        if envs:
            envDict["GO_FAILPOINTS"] = ";".join(envs)

        if self.id == 1:
            self.process = shell(
                [self.appPath, "-c", self.configPath], wait=False, env=envDict
            )
        else:
            self.process = shell(
                [self.appPath, "-c", self.configPath, "-j"], wait=False, env=envDict
            )

    def stop(self):
        try:
            self.process.kill()
            self.process.wait()
        except:
            pass

    def alive(self) -> bool:
        if hasattr(self, "process"):
            return self.process.poll() == None
        else:
            return False

    def getApiPath(self):
        return f"http://127.0.0.1:809{self.id}"

    def activeFailpoints(self, failpoints: list[dict]):
        if self.alive() == False:
            raise Exception(f"db node {self.id} is not running")

        requests.put(
            f"{self.getApiPath()}/api/txn/failpoint",
            json=failpoints,
        )

    def getLeader(self) -> int:
        if self.alive() == False:
            raise Exception(f"db node {self.id} is not running")

        r = requests.get(f"{self.getApiPath()}/api/txn/leader")
        res = r.json()
        return res["id"]

    def getKeys(self, keys: list[str]) -> dict:
        if self.alive() == False:
            raise Exception(f"db node {self.id} is not running")

        r = requests.post(f"{self.getApiPath()}/api/txn/get/keys", json=keys)
        res = r.json()
        return res

    def setKeys(self, keyValues: dict):
        if self.alive() == False:
            raise Exception(f"db node {self.id} is not running")

        requests.post(f"{self.getApiPath()}/api/txn/set/keys", json=keyValues)

    def clearData(self, includeLog=True):
        try:
            shutil.rmtree(getDataPath(self.id))
        except FileNotFoundError:
            pass

        try:
            shutil.rmtree(getWalPath(self.id))
        except FileNotFoundError:
            pass

        if includeLog:
            try:
                shutil.rmtree(getLogDir(self.id))
            except FileNotFoundError:
                pass

    def getGrpcAddr(self):
        return f"127.0.0.1:808{self.id}"

    def removeNode(self, id: int):
        if self.alive() == False:
            raise Exception(f"db node {self.id} is not running")

        requests.delete(f"{self.getApiPath()}/api/txn/node?id={id}")

    def addNode(self, id: int, addr: str):
        if self.alive() == False:
            raise Exception(f"db node {self.id} is not running")

        requests.post(f"{self.getApiPath()}/api/txn/node?id={id}&addr={addr}")

    def waitClose(self):
        while True:
            if self.alive() == False:
                return
            else:
                time.sleep(1)


if not exists(CONFIGPATH):
    os.makedirs(CONFIGPATH)

dbDict = dict()
dbDict[1] = DB(1, getConfigPath(1))
dbDict[2] = DB(2, getConfigPath(2))
dbDict[3] = DB(3, getConfigPath(3))


def GetDB(id) -> DB:
    if id < 1 or id > 3:
        return None
    return dbDict[id]


def StartAll():
    StopAll()
    for db in dbDict.values():
        db.start()


def ClearAll():
    StopAll()
    for db in dbDict.values():
        db.clearData()


def StopAll():
    try:
        shell("pkill -9 -f debug", wait=True)
    except:
        pass


def WaitLeader() -> DB:
    for db in dbDict.values():
        if db.alive():
            while True:
                try:
                    leader = db.getLeader()
                    if leader == 0:
                        time.sleep(1)
                        continue
                    else:
                        assert leader > 0 and leader <= 3
                        print(f"{db.id} return current leader: {leader}")
                        return GetDB(leader)
                except Exception:
                    time.sleep(1)

    raise Exception("none alive nodes")


def ForEachDB(func):
    for db in dbDict.values():
        func(db)
