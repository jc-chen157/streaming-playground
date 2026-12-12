"""Scope StarRocks objects to a unique database for one fixture or trial."""
from contextlib import contextmanager
import os
import secrets

import pymysql

from benchmarks.starrocks import stack
from benchmarks.starrocks.layouts import loader


def connect(state):
    host = state.get("sql_host", "127.0.0.1")
    password = os.environ[state["password_env"]] if "password_env" in state else ""
    return pymysql.connect(host=host, port=state["ports"]["sql"], user=state.get("user", "root"),
                           password=password, autocommit=True, connect_timeout=8,
                           read_timeout=60, init_command="SET time_zone = '+00:00'")


def query(conn, sql, args=None):
    with conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall()


@contextmanager
def database(state):
    name = "usage_" + secrets.token_hex(10)
    with connect(state) as conn:
        query(conn, f"CREATE DATABASE {name}")
        try:
            yield conn, name
        finally:
            with connect(state) as cleanup:
                query(cleanup, f"DROP DATABASE IF EXISTS {name}")


@contextmanager
def loading(state, conn, name, layout, starts, delta=False, batch_s=5):
    sql = loader.start(conn, name, layout, stack.DELTA if delta else state.get("topic", stack.RAW),
                       state.get("brokers", "kafka:29092"),
                       state.get("registry", "http://registry:8080" + stack.REGISTRY), starts,
                       delta=delta, batch_s=batch_s, shared=state["profile"] == "hybrid",
                       replicas=state.get("replicas", 1))
    try:
        yield sql
    finally:
        with connect(state) as cleanup:
            loader.stop(cleanup, name, layout)
