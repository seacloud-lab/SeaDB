#!/usr/bin/env python3

import os

from utils import setup_logging, shell
from os.path import abspath, join

TOPDIR = abspath(join(os.getcwd()))


def build():
    os.chdir(TOPDIR)
    shell("failpoint-ctl enable")

    os.chdir(join(TOPDIR, "storage", "rkv", "debug"))
    shell("go build")


def main():
    build()
    os.chdir(TOPDIR)
    shell("pytest --instafail -s -m finished ", env=dict(os.environ))


if __name__ == "__main__":
    os.chdir(TOPDIR)
    setup_logging()
    main()
