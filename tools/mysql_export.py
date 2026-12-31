"""Read-only MySQL exports for the ib-sync REST client."""

import asyncio
import hashlib
import hmac
import json
import os
import re
import socket
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Literal

import pymysql
import sqlglot
import zstandard
from fastapi import Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlglot import exp, Dialect
from sqlglot.tokens import TokenType
from starlette.responses import JSONResponse, Response

from utils.config import config
from utils.logger import logger
from utils.mysql_pool import mysql_pool

DATA_PATH = "/api/mysql/export/data"
ROW_LIMIT = 5_000_000
BATCH_SIZE = 5_000
BINARY_TYPES = {
    "bit", "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob",
    "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring",
    "multipolygon", "geometrycollection", "geomcollection",
}
ESCAPES = str.maketrans({
    "\\": r"\\", "\t": r"\t", "\r": r"\r", "\n": r"\n",
    "\0": r"\0", "\b": r"\b", "\x1a": r"\Z",
})
NUMBER = re.compile(r"-?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?\Z")
STRING_ESCAPES = {"0": "\0", "b": "\b", "n": "\n", "r": "\r", "t": "\t", "Z": "\x1a",
                  "%": r"\%", "_": r"\_"}
INFIX = {
    exp.EQ: "=", exp.NEQ: "<>", exp.GT: ">", exp.GTE: ">=", exp.LT: "<",
    exp.LTE: "<=", exp.NullSafeEQ: "<=>", exp.Like: "LIKE",
    exp.And: "AND", exp.Or: "OR",
}


class SchemaRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    database_id: str = Field(min_length=1, max_length=256)
    type: Literal["create_database", "create_table"]
    table: str | None = Field(default=None, min_length=1, max_length=64)


class DataRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    database_id: str = Field(min_length=1, max_length=256)
    table: str = Field(min_length=1, max_length=64)
    where: str | None = Field(default=None, max_length=8192)


class ExportError(Exception):
    def __init__(self, code, status=400):
        self.code = code
        self.status = status
        super().__init__(code)


def quote(name):
    return "`" + name.replace("`", "``") + "`"


def authorize(database_id, authorization):
    token = os.environ.get("IB_MYSQL_EXPORT_TOKEN")
    if not token or not hmac.compare_digest(
        (authorization or "").encode(), f"Bearer {token}".encode()
    ):
        raise HTTPException(401, detail={"code": "EXPORT_AUTH_REQUIRED"},
                            headers={"WWW-Authenticate": "Bearer"})
    name = mysql_pool.get_database_by_unique_id(database_id)
    allowed = config.get("mysql.export.databases", [])
    if not name or not isinstance(allowed, list) or database_id not in allowed:
        raise HTTPException(403, detail={"code": "DATABASE_NOT_ALLOWED"})
    return name


def require_base_table(cursor, database, table):
    cursor.execute(
        "SELECT TABLE_NAME FROM information_schema.TABLES "
        "WHERE BINARY TABLE_SCHEMA = %s AND BINARY TABLE_NAME = %s AND TABLE_TYPE = 'BASE TABLE'",
        (database, table),
    )
    if cursor.fetchone() is None:
        raise ExportError("BASE_TABLE_NOT_FOUND", 404)


def table_columns(cursor, database, table):
    cursor.execute(
        "SELECT COLUMN_NAME, DATA_TYPE, EXTRA FROM information_schema.COLUMNS "
        "WHERE BINARY TABLE_SCHEMA = %s AND BINARY TABLE_NAME = %s ORDER BY ORDINAL_POSITION",
        (database, table),
    )
    return cursor.fetchall()  # Table metadata only.


def mysql_string(literal):
    quote_char = literal[0]
    pattern = re.compile(r"\\(.)|" + re.escape(quote_char * 2), re.DOTALL)
    return pattern.sub(
        lambda match: STRING_ESCAPES.get(match[1], match[1]) if match[1] else quote_char,
        literal[1:-1],
    )


def condition(source, columns):
    """Compile the same closed, typed predicate that the importer receives."""
    if source is None:
        return None, ""
    try:
        dialect = Dialect.get_or_raise("mysql")
        tokens = dialect.tokenize(source)
        for token in tokens:
            if token.token_type is TokenType.SEMICOLON or token.comments:
                raise ValueError()
            if token.token_type is TokenType.STRING:
                token.text = mysql_string(source[token.start:token.end + 1])
        statements = dialect.parser().parse(tokens, source)
        if len(statements) != 1 or statements[0] is None:
            raise ValueError()
        names = {name.lower(): name for name in columns}
        return condition_node(statements[0], names)
    except (sqlglot.errors.SqlglotError, ValueError, RecursionError):
        raise ExportError("INVALID_WHERE") from None


def condition_node(node, names, depth=0):
    if depth > 32 or node.comments:
        raise ValueError()

    def child(expr):
        return condition_node(expr, names, depth + 1)

    kind = type(node)
    if kind is exp.Paren:
        return child(node.this)
    if kind is exp.Column and not node.table and not node.db and not node.catalog:
        name = names.get(node.name.lower())
        if name is not None:
            return {"op": "column", "value": name}, quote(name)
    if kind is exp.Literal and node.is_string:
        return {"op": "text", "value": node.this}, "CONVERT(X'%s' USING utf8mb4)" % (
            node.this.encode("utf-8").hex(),
        )
    if kind is exp.Literal or (
        kind is exp.Neg and type(node.this) is exp.Literal and not node.this.is_string
    ):
        value = node.this if kind is exp.Literal else "-" + node.this.this
        if NUMBER.fullmatch(value):
            return {"op": "number", "value": value}, value
    if kind in (exp.Null, exp.Boolean):
        op = node.sql(dialect="mysql")
        return {"op": op}, op

    if kind in INFIX:
        op, operands = INFIX[kind], [node.this, node.expression]
    elif kind is exp.Not:
        op, operands = "NOT", [node.this]
    elif kind is exp.Is and type(node.expression) in (exp.Null, exp.Boolean):
        op, operands = "IS", [node.this, node.expression]
    elif kind is exp.Between:
        op, operands = "BETWEEN", [node.this, node.args["low"], node.args["high"]]
    elif kind is exp.In and node.expressions and not node.args.get("query"):
        op, operands = "IN", [node.this, *node.expressions]
    else:
        raise ValueError()
    children, parts = zip(*(child(operand) for operand in operands))
    if op == "NOT":
        sql = f"NOT {parts[0]}"
    elif op == "BETWEEN":
        sql = f"{parts[0]} BETWEEN {parts[1]} AND {parts[2]}"
    elif op == "IN":
        sql = f"{parts[0]} IN ({', '.join(parts[1:])})"
    else:
        sql = f"{parts[0]} {op} {parts[1]}"
    return {"op": op, "args": children}, f"({sql})"


def encode(value):
    if value is None:
        return r"\N"
    if isinstance(value, datetime):
        return value.isoformat(sep=" ", timespec="microseconds")
    if isinstance(value, timedelta):
        micros = (value.days * 86400 + value.seconds) * 1_000_000 + value.microseconds
        seconds, fraction = divmod(abs(micros), 1_000_000)
        hours, remainder = divmod(seconds, 3600)
        minutes, seconds = divmod(remainder, 60)
        return f"{'-' if micros < 0 else ''}{hours:02}:{minutes:02}:{seconds:02}.{fraction:06}"
    return str(value).translate(ESCAPES)


def export_error(exc):
    if isinstance(exc, ExportError):
        return exc.status, exc.code
    if isinstance(exc, TimeoutError):
        return 504, "MYSQL_TIMEOUT"
    if isinstance(exc, pymysql.MySQLError) and exc.args and exc.args[0] in (1044, 1142, 1143):
        return 403, "SOURCE_ACCESS_DENIED"
    if isinstance(exc, pymysql.MySQLError) and exc.args and exc.args[0] in (1969, 3024):
        return 504, "MYSQL_TIMEOUT"
    logger.warning("MySQL export operation failed ({})", type(exc).__name__)
    return 502, "SOURCE_EXPORT_FAILED"


def export_schema(request: SchemaRequest, authorization: str | None = Header(default=None)):
    database = authorize(request.database_id, authorization)
    if (request.type == "create_table") != (request.table is not None):
        raise HTTPException(400, detail={"code": "INVALID_SCHEMA_REQUEST"})
    try:
        with mysql_pool.get_stream_connection(request.database_id) as conn, conn.cursor() as cursor:
            conn.set_character_set("utf8mb4")
            cursor.execute("SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION'")
            cursor.execute("SET SESSION sql_quote_show_create = 1")
            if request.table is None:
                cursor.execute(f"SHOW CREATE DATABASE {quote(database)}")
                return {"ddl": cursor.fetchone()["Create Database"]}
            require_base_table(cursor, database, request.table)
            cursor.execute(f"SHOW CREATE TABLE {quote(database)}.{quote(request.table)}")
            return {"ddl": cursor.fetchone()["Create Table"]}
    except Exception as exc:
        status, code = export_error(exc)
        raise HTTPException(status, detail={"code": code}) from None


@contextmanager
def streaming_cursor(conn):
    cursor = conn.cursor(pymysql.cursors.SSCursor)
    try:
        yield cursor
    finally:
        # PyMySQL 1.1 also drains an unfinished result in its finalizer.
        # This physical connection is disposable, so abandon any unread result.
        if cursor._result is not None and cursor._result.unbuffered_active:
            cursor._result.unbuffered_active = False
            cursor._result.connection = None
        cursor.close()


class ExportDataResponse(Response):
    """Pull one batch at a time with backpressure and cancel the disposable socket."""

    def __init__(self, request, database):
        self.request = request
        self.database = database
        self.stopped = threading.Event()
        self.connection_socket = None
        self.boundary = uuid.uuid4().hex.encode()
        super().__init__(media_type=f"multipart/mixed; boundary={self.boundary.decode()}")

    def stop(self):
        self.stopped.set()
        if self.connection_socket is not None:
            try:
                self.connection_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def chunks(self):
        request = self.request
        with mysql_pool.get_stream_connection(request.database_id, self.stopped) as conn:
            # PyMySQL has no concurrent cancellation API. Shutdown only the
            # socket; its owning thread closes the connection in the context manager.
            self.connection_socket = conn._sock
            if self.stopped.is_set():
                return
            conn.set_character_set("utf8mb4")
            with conn.cursor() as cursor:
                cursor.execute("SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION'")
                cursor.execute("SET SESSION time_zone = '+00:00'")
                cursor.execute("START TRANSACTION READ ONLY")
                require_base_table(cursor, self.database, request.table)
                columns = table_columns(cursor, self.database, request.table)
            where, predicate = condition(request.where, [column["COLUMN_NAME"] for column in columns])
            projections, layout = [], []
            for column in columns:
                if "VIRTUAL GENERATED" in column["EXTRA"] or "STORED GENERATED" in column["EXTRA"]:
                    continue
                name, dtype = column["COLUMN_NAME"], column["DATA_TYPE"]
                binary = dtype in BINARY_TYPES
                projection = quote(name)
                projections.append(f"HEX({projection})" if binary else projection)
                layout.append({"name": name, "hex": binary})

            table = f"{quote(self.database)}.{quote(request.table)}"
            query = f"SELECT {', '.join(projections)} FROM {table}"
            if predicate:
                query += f" WHERE {predicate}"
            with streaming_cursor(conn) as cursor:
                cursor.execute(f"{query} LIMIT {ROW_LIMIT + 1}")
                yield b"--" + self.boundary + b"\r\nContent-Type: application/zstd\r\n\r\n"

                digest = hashlib.sha256()
                compressor = zstandard.ZstdCompressor(write_checksum=True).compressobj()
                rows = 0
                overflow = False
                while not self.stopped.is_set():
                    batch = cursor.fetchmany(BATCH_SIZE)
                    if not batch:
                        break
                    pending = bytearray()
                    for row in batch:
                        if self.stopped.is_set():
                            return
                        if rows == ROW_LIMIT:
                            overflow = True
                            break
                        line = ("\t".join(map(encode, row)) + "\n").encode("utf-8")
                        pending.extend(compressor.compress(line))
                        rows += 1
                        if len(pending) >= 128 * 1024:
                            digest.update(pending)
                            yield bytes(pending)
                            pending.clear()
                    if pending:
                        digest.update(pending)
                        yield bytes(pending)
                    if overflow:
                        break
                if self.stopped.is_set():
                    return
                final = compressor.flush()
                digest.update(final)
                yield final
        result = (
            {"ok": False, "code": "ROW_LIMIT_EXCEEDED"} if overflow else
            {"ok": True, "rows": rows, "sha256": digest.hexdigest(), "columns": layout, "where": where}
        )
        yield (
            b"\r\n--" + self.boundary + b"\r\nContent-Type: application/json\r\n\r\n"
            + json.dumps(result, ensure_ascii=False).encode() + b"\r\n--" + self.boundary + b"--\r\n"
        )

    async def __call__(self, scope, receive, send):
        async def disconnected():
            while (await receive())["type"] != "http.disconnect":
                pass

        watcher = asyncio.create_task(disconnected())
        iterator = self.chunks()
        pending = None
        started = False
        try:
            while True:
                pending = asyncio.create_task(asyncio.to_thread(next, iterator, None))
                done, _ = await asyncio.wait((watcher, pending), return_when=asyncio.FIRST_COMPLETED)
                if watcher in done:
                    return
                chunk = pending.result()
                if chunk is None:
                    break
                if not started:
                    started = True
                    await send({
                        "type": "http.response.start", "status": 200,
                        "headers": [(b"content-type", self.media_type.encode()),
                                    (b"cache-control", b"no-store"), (b"x-accel-buffering", b"no")],
                    })
                await send({"type": "http.response.body", "body": chunk, "more_body": True})
            await send({"type": "http.response.body", "body": b""})
        except Exception as exc:
            status, code = export_error(exc)
            if started:
                raise RuntimeError(code) from None
            await JSONResponse({"detail": {"code": code}}, status_code=status)(scope, receive, send)
        finally:
            watcher.cancel()
            self.stop()
            if pending is not None:
                await asyncio.gather(pending, return_exceptions=True)
            await asyncio.to_thread(iterator.close)


async def export_data(request: DataRequest, authorization: str | None = Header(default=None)):
    database = authorize(request.database_id, authorization)
    if request.where is not None and not request.where.strip():
        raise HTTPException(400, detail={"code": "INVALID_WHERE"})
    if "where" in request.model_fields_set and request.where is None:
        raise HTTPException(400, detail={"code": "INVALID_WHERE"})
    return ExportDataResponse(request, database)
