"""Opt-in MySQL 8.4 integration test. Provisions two private local instances."""

import argparse
import concurrent.futures
from contextlib import ExitStack, closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import pty
import re
import select
import shlex
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import urllib.error
import urllib.request

import pymysql

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "local-integration-fixture"
READER_PASSWORD = "isolated-reader-password"
SCHEMA = "sync_fixture"


def port():
    with closing(socket.socket()) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def eventually(check, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.05)
    raise AssertionError("timed out waiting for test condition")


@contextmanager
def child(args, logs, **kwargs):
    with logs.open("ab") as out:
        process = subprocess.Popen(args, stdout=out, stderr=out, **kwargs)
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(20)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def connect(path, **kwargs):
    return pymysql.connect(unix_socket=str(path), user="root", charset="utf8mb4", autocommit=True,
                           init_command="SET time_zone = '+00:00'", **kwargs)


def query(conn, sql, params=None):
    with conn.cursor() as cursor:
        cursor.execute(sql, params)
        return cursor.fetchall() if cursor.description else None


@contextmanager
def mysql(binary, path, tcp_port=None):
    path.mkdir(mode=0o700)
    (path / "data").mkdir()
    (path / "files").mkdir()
    sock = path / "mysql.sock"
    options = [binary, "--no-defaults", f"--datadir={path / 'data'}",
               f"--socket={sock}", f"--pid-file={path / 'mysql.pid'}",
               f"--secure-file-priv={path / 'files'}", "--mysqlx=OFF", "--skip-log-bin",
               "--innodb-buffer-pool-size=128M"]
    if tcp_port:
        options += [f"--port={tcp_port}", "--bind-address=127.0.0.1", "--local-infile=OFF"]
    else:
        options += ["--skip-networking", "--local-infile=ON"]
    with (path / "init.log").open("wb") as output:
        subprocess.run([*options, "--initialize-insecure"], stdout=output, stderr=output, check=True)
    with child(options, path / "server.log") as proc:
        def ready():
            if proc.poll() is not None:
                raise AssertionError(f"mysqld exited, see {path / 'server.log'}")
            try:
                return connect(sock)
            except pymysql.MySQLError:
                return None

        with eventually(ready) as conn:
            actual, version = query(conn, "SELECT @@datadir, VERSION()")[0]
            assert Path(actual).resolve() == (path / "data").resolve()
            print(f"{path.name} MySQL {version} private datadir verified", flush=True)
            yield conn, sock


def serve(source_port, http_port, timeout):
    import asyncio

    sys.path.insert(0, str(ROOT))
    from utils.config import config

    config._config = {
        "mysql": {
            "nodes": [
                {"name": node, "host": "127.0.0.1", "port": source_port,
                 "username": "sync_read", "password": READER_PASSWORD,
                 "databases": [SCHEMA, "hidden_fixture"], "max_connections": 4}
                for node in ("north", "south")
            ],
            "export": {"databases": [f"north_{SCHEMA}", f"south_{SCHEMA}"], "timeout": timeout},
        },
    }
    os.environ["IB_MYSQL_EXPORT_TOKEN"] = TOKEN
    from main import combined_app
    from tools.mysql_query import mysql_mcp
    import uvicorn

    async def verify_catalog():
        tools = await mysql_mcp.list_tools()
        assert {tool.name for tool in tools} == {"list_databases", "search_tables", "describe", "query"}

    asyncio.run(verify_catalog())
    uvicorn.run(combined_app, host="127.0.0.1", port=http_port, lifespan="off", access_log=False)


def rest(url, endpoint, data, token=TOKEN):
    return urllib.request.urlopen(urllib.request.Request(
        url + "/api/mysql/export/" + endpoint, json.dumps(data).encode(),
        headers={"Content-Type": "application/json", **({"Authorization": "Bearer " + token} if token else {})},
    ), timeout=120)


SAMPLES = """(
    id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    bucket INT NOT NULL,
    msg VARCHAR(32),
    raw BLOB,
    amount DECIMAL(65,30),
    dt DATETIME(6),
    ts TIMESTAMP(6),
    extra VARBINARY(20) INVISIBLE,
    mask BIT(9),
    span TIME(6),
    site POINT SRID 4326,
    msg_bytes INT GENERATED ALWAYS AS (LENGTH(msg)) STORED,
    next_bucket INT GENERATED ALWAYS AS (bucket+1) VIRTUAL
) ENGINE=InnoDB"""


def setup(source):
    query(source, f"CREATE DATABASE {SCHEMA} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
    query(source, "CREATE DATABASE hidden_fixture")
    query(source, "CREATE USER 'sync_read'@'127.0.0.1' IDENTIFIED BY %s", (READER_PASSWORD,))
    query(source, f"GRANT SELECT ON {SCHEMA}.* TO 'sync_read'@'127.0.0.1'")
    query(source, f"USE {SCHEMA}")
    query(source, "CREATE TABLE samples " + SAMPLES)
    query(source, "CREATE VIEW sample_view AS SELECT id FROM samples")
    for table in ("other_a", "other_b", "warnings"):
        query(source, f"CREATE TABLE {table} (id INT PRIMARY KEY, bucket INT, msg VARCHAR(32))")
        query(source, f"INSERT INTO {table} VALUES (1, 1, 'source'), (2, 2, 'outside')")
    with source.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO samples (id,bucket,msg,raw,amount,dt,ts,extra,mask,span)"
            " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            [
                (1, 1, None, None, None, None, None, None, None, None),
                (2, 1, "", b"", "0.000000000000000000000000000001",
                 "2026-12-31 03:04:05.000001", "2026-12-31 03:04:05.000001", b"", 0, "0:00:00"),
                (3, 1, r"\N", b"\x00\xff\t\r\n\\N", "-0.000000000000000000000000000001",
                 "2026-12-31 23:59:59.999999", "2026-12-31 23:59:59.999999", b"\\N", 255, "-33:04:05.000001"),
                (4, 1, "中文😀\t\r\n\0\\\b\x1a", bytes(range(256)),
                 "12345678901234567890123456789012345.123456789012345678901234567890",
                 "2026-12-31 03:04:05.123456", "2026-12-31 03:04:05.654321", b"\xff\x00", 511, "837:59:59.123456"),
                (5, 2, "NULL", b"NULL", "1.250000000000000000000000000000",
                 "2026-12-31 03:04:05.000000", "2026-12-31 03:04:05.000000", b"NULL", 256, None),
            ],
        )
    query(source, "UPDATE samples SET site=ST_GeomFromText('POINT(12 34)',4326) WHERE id=4")


def job_state(home, task_id):
    with closing(sqlite3.connect(home / ".ib-sync" / "queue.sqlite")) as conn:
        return conn.execute("SELECT status FROM tasks WHERE id = ?", (task_id,)).fetchone()[0]


def worker_pids(home):
    lock = home / ".ib-sync" / "worker.lock"
    if not lock.exists():
        return []
    output = subprocess.run(["lsof", "-t", str(lock)], capture_output=True, text=True)
    return [int(pid) for pid in output.stdout.split()]


class CLI:
    def __init__(self, cli, home, url, target):
        self.home = home
        self.cli = cli
        self.directory = home / ".ib-sync"
        self.directory.mkdir(parents=True, mode=0o700)
        self.configure(url, target)

    def configure(self, url, target):
        config = self.directory / "config.toml"
        config.write_text(
            f'ib_url = {json.dumps(url)}\nib_token = {json.dumps(TOKEN)}\n'
            f'mysql_network = "unix"\nmysql_address = {json.dumps(str(target))}\n'
            'mysql_user = "root"\nmysql_password = ""\nmysql_tls = false\n'
        )
        config.chmod(0o600)

    def launch(self, *args):
        return subprocess.run([self.cli, *args], env={**os.environ, "HOME": str(self.home)},
                              capture_output=True, text=True, timeout=10)

    def submit(self, table, *args, node="north"):
        result = self.launch(f"{node}_{SCHEMA}.{table}", *args)
        assert result.returncode == 0, result.stderr
        path = Path(result.stdout.strip())
        assert path.is_absolute() and path.is_file(), path
        return path

    def wait(self, path, status="succeeded", timeout=30):
        task_id = int(path.stem)

        def terminal():
            state = job_state(self.home, task_id)
            return state if state in ("succeeded", "failed") else None

        result = eventually(terminal, timeout=timeout)
        message = path.read_text()
        assert result == status, message
        assert TOKEN not in message and READER_PASSWORD not in message
        return message

    def idle(self):
        eventually(lambda: not worker_pids(self.home))
        assert not list((self.directory / "work").glob("*.part"))


@contextmanager
def proxy(url, fault):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            endpoint = self.path.rsplit("/", 1)[-1]
            with rest(url, endpoint, payload) as upstream:
                self.send_response(upstream.status)
                self.send_header("Content-Type", upstream.headers["Content-Type"])
                self.end_headers()
                result = fault(payload, upstream) if endpoint == "data" else upstream.read()
                try:
                    self.wfile.write(result)
                except (BrokenPipeError, ConnectionResetError):
                    pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


def snapshot(conn, where="TRUE"):
    return query(conn, f"SELECT id,bucket,HEX(msg),HEX(raw),amount,dt,ts,HEX(extra),mask,span,HEX(site),ST_SRID(site),"
                       f"msg_bytes,next_bucket FROM {SCHEMA}.samples WHERE {where} ORDER BY id")


def verify_rest(url):
    common = {"database_id": f"north_{SCHEMA}"}
    for payload, token, status in [
        ({"table": "samples"}, "", 401),
        ({"table": "samples", "database_id": "north_hidden_fixture"}, TOKEN, 403),
        ({"table": "sample_view"}, TOKEN, 404),
        *[({"table": "samples", "where": invalid}, TOKEN, 400) for invalid in (
            "", None, "sleep(10)", "other.samples.id = 1", "id IN (SELECT id FROM samples)",
            "id = 1; DELETE FROM samples", "id=1 LIMIT 1", "id=1;")],
    ]:
        try:
            rest(url, "data", {**common, **payload}, token)
        except urllib.error.HTTPError as error:
            assert error.code == status, (payload, error.code)
        else:
            raise AssertionError(payload)
    with rest(url, "schema", {**common, "type": "create_database"}) as result:
        assert set(json.load(result)) == {"ddl"}
    with rest(url, "schema", {**common, "type": "create_table", "table": "samples"}) as result:
        assert "GENERATED ALWAYS" in json.load(result)["ddl"]
    print("REST DDL, authentication, allowlist, views, unsafe WHERE and unchanged MCP tool catalog passed", flush=True)


def verify_init(cli, home):
    home.mkdir(mode=0o700)
    answers = [
        ("IB base URL", "https://localhost:49000"),
        ("IB bearer token", TOKEN),
        ("Target MySQL network", ""),
        ("Target MySQL host:port", "localhost:3306"),
        ("Target MySQL user", "test_target"),
        ("Target MySQL password", "target-fixture-secret"),
        ("Verify target MySQL TLS", ""),
    ]
    master, slave = pty.openpty()
    buffer = b""
    try:
        with subprocess.Popen([cli, "init"], env={**os.environ, "HOME": str(home)},
                              stdin=slave, stdout=slave, stderr=slave) as process:
            try:
                for prompt, value in answers:
                    while prompt.encode() not in buffer:
                        assert select.select([master], [], [], 5)[0], prompt
                        buffer += os.read(master, 4096)
                    os.write(master, (value + "\r").encode())
                assert process.wait(5) == 0
                while select.select([master], [], [], 0)[0]:
                    buffer += os.read(master, 4096)
            finally:
                if process.poll() is None:
                    process.kill()
    finally:
        os.close(slave)
        os.close(master)
    directory = home / ".ib-sync"
    config = directory / "config.toml"
    settings = tomllib.loads(config.read_text())
    assert directory.stat().st_mode & 0o777 == 0o700 and config.stat().st_mode & 0o777 == 0o600
    assert settings["ib_token"] == TOKEN and settings["mysql_password"] == answers[5][1] and settings["mysql_tls"]
    assert TOKEN.encode() not in buffer and answers[5][1].encode() not in buffer
    print("Interactive init suppressed secrets and wrote private configuration", flush=True)


def verify_modes(cli, source, target):
    assert cli.launch(f"north_{SCHEMA}.samples", "--append").returncode != 0
    cli.wait(cli.submit("samples"))
    assert snapshot(source) == snapshot(target)
    query(target, f"ALTER TABLE {SCHEMA}.samples AUTO_INCREMENT=1000")
    query(target, f"UPDATE {SCHEMA}.samples SET msg='keep outside' WHERE bucket=2")
    outside = snapshot(target, "bucket=2")
    for _ in range(2):
        log = cli.wait(cli.submit("samples", "--where", "bucket BETWEEN 1 AND 1 AND id IS NOT NULL", "--append"))
        assert "append transaction committed" in log and "DROP TABLE" not in log
        assert snapshot(target, "bucket=1") == snapshot(source, "bucket=1")
        assert snapshot(target, "bucket=2") == outside
    query(source, f"DELETE FROM {SCHEMA}.samples WHERE id=2")
    cli.wait(cli.submit("samples", "--where", "id=2", "--append"))
    assert snapshot(target, "id=2") == () and snapshot(target, "bucket=2") == outside
    cli.wait(cli.submit("samples", "--where", "id=3"))
    assert snapshot(source, "id=3") == snapshot(target)
    cli.wait(cli.submit("samples", "--where", "id=-1"))
    assert snapshot(target) == ()
    cli.wait(cli.submit("samples"))
    query(target, f"ALTER TABLE {SCHEMA}.samples ADD COLUMN extra_target INT")
    log = cli.wait(cli.submit("samples", "--where", "bucket=1", "--append"))
    assert "discard ALL" in log and "DROP TABLE" in log
    assert snapshot(source, "bucket=1") == snapshot(target)
    cli.wait(cli.submit("samples"))
    query(target, "SET GLOBAL local_infile=OFF")
    try:
        log = cli.wait(cli.submit("samples", "--where", "id=1"), "failed")
        assert "LOCAL INFILE is disabled" in log and snapshot(source) == snapshot(target)
    finally:
        query(target, "SET GLOBAL local_infile=ON")
    cli.idle()
    print("Missing schema/table, full and filtered overwrite, repeat/zero-row append, drift and LOCAL INFILE passed", flush=True)


def verify_failures(cli, source, target, url, target_sock):
    baseline = snapshot(target)
    assert baseline

    for name, fault, marker in [
        ("truncated data", lambda _, upstream: upstream.read(150), "missing export result"),
        ("missing closing line bytes", lambda _, upstream: upstream.read()[:-2], "incomplete export response"),
        ("incorrect checksum", lambda _, upstream: re.sub(rb'"sha256": "[0-9a-f]{64}"',
            b'"sha256": "' + b"0" * 64 + b'"', upstream.read()), "SHA-256 mismatch"),
    ]:
        with proxy(url, fault) as endpoint:
            cli.configure(endpoint, target_sock)
            log = cli.wait(cli.submit("samples"), "failed")
            assert marker in log or "download interrupted" in log, (name, log)
            assert not re.search(r"\d TRUNCATE TABLE", log) and snapshot(target) == baseline
            cli.idle()
            eventually(lambda: not query(source, "SELECT ID FROM information_schema.PROCESSLIST WHERE USER='sync_read'"))

    cli.configure(url, target_sock)
    cli.wait(cli.submit("warnings"))
    query(target, f"UPDATE {SCHEMA}.warnings SET msg='rollback baseline' WHERE id=1")
    query(source, f"INSERT INTO {SCHEMA}.warnings VALUES (3,1,'duplicate target key')")
    query(target, f"INSERT INTO {SCHEMA}.warnings VALUES (3,2,'preserved outside')")
    warnings = lambda: query(target, f"SELECT * FROM {SCHEMA}.warnings ORDER BY id")
    original = warnings()
    log = cli.wait(cli.submit("warnings", "--where", "bucket=1", "--append"), "failed")
    assert "warnings=1" in log and "rolled back" in log and warnings() == original, log
    cli.idle()
    print("Broken/missing tail and wrong digest preserved target; duplicate-key LOAD warning rolled back append", flush=True)


def verify_queue(cli, url, target_sock):
    active = set()
    overlaps = set()
    mutex = threading.Lock()
    release = threading.Event()
    observed_two = threading.Event()

    def hold(payload, upstream):
        key = payload["table"]
        with mutex:
            if key in active or len(active) >= 2:
                overlaps.add(key)
            active.add(key)
            if len(active) == 2:
                observed_two.set()
        release.wait(15)
        try:
            return upstream.read()
        finally:
            with mutex:
                active.discard(key)

    with proxy(url, hold) as endpoint, concurrent.futures.ThreadPoolExecutor(6) as threads:
        cli.configure(endpoint, target_sock)
        first = cli.submit("samples")
        eventually(lambda: "samples" in active)
        same = cli.submit("samples", node="south")
        jobs = [threads.submit(cli.submit, table) for table in ("other_a", "other_b", "other_a", "other_b")]
        paths = [j.result() for j in jobs]
        assert observed_two.wait(10)
        assert job_state(cli.home, int(same.stem)) == "queued"
        with closing(sqlite3.connect(cli.directory / "queue.sqlite")) as conn:
            db_running = conn.execute("SELECT count(*) FROM tasks WHERE status='running'").fetchone()[0]
        assert db_running == 2 and not overlaps
        release.set()
        for path in [first, same, *paths]:
            cli.wait(path)
        assert not overlaps
        cli.idle()

    hold_open = threading.Event()
    started = threading.Event()

    def block(_, upstream):
        started.set()
        hold_open.wait(15)
        return upstream.read()

    with proxy(url, block) as endpoint:
        cli.configure(endpoint, target_sock)
        interrupted = cli.submit("samples")
        assert started.wait(10)
        pids = worker_pids(cli.home)
        assert len(pids) == 1
        queued = cli.submit("samples", node="south")
        os.kill(pids[0], signal.SIGKILL)
        eventually(lambda: not worker_pids(cli.home))
        hold_open.set()
        cli.configure(url, target_sock)
        newer = cli.submit("other_a")
        assert "worker exited" in cli.wait(interrupted, "failed")
        cli.wait(queued)
        cli.wait(newer)
        cli.idle()
    listing = cli.launch("list")
    assert listing.returncode == 0 and "succeeded" in listing.stdout and "failed" in listing.stdout
    print("Concurrent submissions, FIFO eligible dispatch, two slots, real-table alias lock, worker death/restart and idle exit passed",
          flush=True)


def verify_ssh(cli, url, target_sock, evidence):
    import getpass

    sshd = shutil.which("sshd")
    if sshd is None:
        raise RuntimeError("local SSH disconnect check requires sshd")
    user = getpass.getuser()
    with tempfile.TemporaryDirectory(dir=evidence, prefix="ssh-") as folder:
        path = Path(folder)
        for key in ("host", "client"):
            subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(path / key)], check=True)
        ssh_port = port()
        config = path / "sshd_config"
        config.write_text(
            f"Port {ssh_port}\nListenAddress 127.0.0.1\nHostKey {path / 'host'}\n"
            f"PidFile {path / 'pid'}\nAuthorizedKeysFile {path / 'client.pub'}\n"
            f"AllowUsers {user}\nAuthenticationMethods publickey\n"
            "StrictModes no\nUsePAM no\nPasswordAuthentication no\nPermitRootLogin no\nDisableForwarding yes\n"
        )
        known_hosts = path / "known_hosts"
        known_hosts.write_text(f"[127.0.0.1]:{ssh_port} " + (path / "host.pub").read_text())
        release = threading.Event()
        started = threading.Event()

        def hold(_, upstream):
            started.set()
            release.wait(10)
            return upstream.read()

        with child([sshd, "-D", "-e", "-f", str(config)], evidence / "ssh.log") as ssh_server, proxy(url, hold) as endpoint:
            def listening():
                if ssh_server.poll() is not None:
                    raise RuntimeError(f"isolated sshd exited, see {evidence / 'ssh.log'}")
                try:
                    with socket.create_connection(("127.0.0.1", ssh_port), timeout=0.3):
                        return True
                except OSError:
                    return False

            eventually(listening, timeout=5)
            cli.configure(endpoint, target_sock)
            result = subprocess.run([
                "ssh", "-F", "/dev/null", "-T", "-i", str(path / "client"),
                "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes",
                "-o", f"UserKnownHostsFile={known_hosts}", "-o", "StrictHostKeyChecking=yes",
                "-p", str(ssh_port), f"{user}@127.0.0.1",
                shlex.join(["env", f"HOME={cli.home}", cli.cli, f"north_{SCHEMA}.samples"]),
            ], capture_output=True, text=True, timeout=10)
            assert result.returncode == 0, result.stderr
            task_log = Path(result.stdout.strip())
            assert started.wait(5)
            assert job_state(cli.home, int(task_log.stem)) == "running"
            release.set()
            cli.wait(task_log)
            cli.idle()
            cli.configure(url, target_sock)
    print("Detached worker completed after its OpenSSH submission session had closed", flush=True)


def verify_large(cli, source, target, server, url):
    query(source, "CREATE TABLE digits (n INT PRIMARY KEY)")
    query(source, "INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)")
    query(source, "CREATE TABLE large_rows (id INT NOT NULL PRIMARY KEY)")
    for prefix in range(5):
        query(source,
              f"INSERT INTO large_rows SELECT {prefix}*1000000+a.n*100000+b.n*10000+c.n*1000+"
              "d.n*100+e.n*10+f.n+1 FROM digits a CROSS JOIN digits b CROSS JOIN digits c "
              "CROSS JOIN digits d CROSS JOIN digits e CROSS JOIN digits f "
              "ORDER BY a.n,b.n,c.n,d.n,e.n,f.n")
    query(source, "INSERT INTO large_rows VALUES (5000001)")
    rss = lambda: int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(server.pid)]))
    baseline = rss()
    peak = baseline
    path = cli.submit("large_rows", "--where", "id <= 5000000")
    deadline = time.monotonic() + 480
    while job_state(cli.home, int(path.stem)) in ("running", "queued") and time.monotonic() < deadline:
        peak = max(peak, rss())
        time.sleep(0.2)
    log = cli.wait(path, timeout=5)
    assert "affected=5000000 expected=5000000 warnings=0" in log
    assert peak - baseline < 96 * 1024, (baseline, peak)
    before = query(target, f"SELECT COUNT(*), MIN(id), MAX(id) FROM {SCHEMA}.large_rows")
    log = cli.wait(cli.submit("large_rows"), "failed", timeout=120)
    assert "row limit exceeded" in log and before == query(
        target, f"SELECT COUNT(*), MIN(id), MAX(id) FROM {SCHEMA}.large_rows")

    # Close a real stream while its SSCursor still has unread rows.
    response = rest(url, "data", {"database_id": f"north_{SCHEMA}", "table": "large_rows"})
    response.read(128 * 1024)
    response.close()
    eventually(lambda: not query(source, "SELECT ID FROM information_schema.PROCESSLIST WHERE USER='sync_read'"))
    cli.idle()
    print(f"5,000,000 imported; 5,000,001 rejected without edits; source RSS {baseline}→{peak} KiB;"
          " live SSCursor disconnect released the source connection", flush=True)


def verify_p1_regressions(cli, source, target):
    query(target, f"CREATE DATABASE {SCHEMA} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
    zero = f"{SCHEMA}.zero_seq"
    for conn in (source, target):
        query(conn, f"CREATE TABLE {zero} (id INT AUTO_INCREMENT PRIMARY KEY, bucket INT NOT NULL) ENGINE=InnoDB")
        query(conn, "SET SESSION sql_mode = 'NO_AUTO_VALUE_ON_ZERO'")
    query(source, f"INSERT INTO {zero} VALUES (0,7),(9,8)")
    query(target, "SET GLOBAL log_output='TABLE'")
    query(target, "SET GLOBAL general_log=ON")
    try:
        for mode, args, expected in (
            ("overwrite", (), ((0, 7), (9, 8))),
            ("append", ("--where", "id = 0", "--append"), ((0, 7), (19, 8))),
        ):
            query(target, f"TRUNCATE TABLE {zero}")
            query(target, f"INSERT INTO {zero} VALUES (0,4),(19,8)")
            log = cli.wait(cli.submit("zero_seq", *args))
            assert "warnings=0" in log and query(target, f"SELECT * FROM {zero} ORDER BY id") == expected
            thread_id, event_time = query(target, "SELECT thread_id,event_time FROM mysql.general_log "
                                          "WHERE argument LIKE 'LOAD DATA LOCAL%zero_seq%' "
                                          "ORDER BY event_time DESC LIMIT 1")[0]
            before = query(target, "SELECT CAST(argument AS CHAR) FROM mysql.general_log WHERE thread_id=%s "
                           "AND command_type='Execute' AND event_time<%s AND argument LIKE 'SET SESSION sql_mode%%' "
                           "ORDER BY event_time DESC LIMIT 1", (thread_id, event_time))
            after = query(target, "SELECT CAST(argument AS CHAR) FROM mysql.general_log WHERE thread_id=%s AND event_time>%s "
                          "AND ((command_type='Execute' AND argument LIKE 'SET SESSION sql_mode%%') "
                          "OR argument='SHOW COUNT(*) WARNINGS') ORDER BY event_time", (thread_id, event_time))
            assert before and "NO_AUTO_VALUE_ON_ZERO" in before[0][0], before
            assert after == (("SHOW COUNT(*) WARNINGS",),
                             ("SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION'",)), after
            print(f"{mode} preserved id=0, LOAD warnings=0, original SQL mode restored on the same connection",
                  flush=True)
    finally:
        query(target, "SET GLOBAL general_log=OFF")

    for table, action in (("tree_cascade", "CASCADE"), ("tree_null", "SET NULL"), ("tree_restrict", "RESTRICT")):
        qualified = f"{SCHEMA}.{table}"
        for conn in (source, target):
            query(conn, f"CREATE TABLE {qualified} (id INT PRIMARY KEY, parent INT, "
                  f"CONSTRAINT fk_{table} FOREIGN KEY(parent) REFERENCES {table}(id) ON DELETE {action}) ENGINE=InnoDB")
            query(conn, f"INSERT INTO {qualified} VALUES (1,NULL),(2,1)")
        snapshot = f"SELECT id,parent FROM {qualified} ORDER BY id"
        before = query(target, snapshot)
        log = cli.wait(cli.submit(table, "--where", "id=1", "--append"), "failed")
        assert query(target, snapshot) == before
        if action == "RESTRICT":
            assert "MySQL error 1451" in log and "rolled back" in log, log
            log = cli.wait(cli.submit(table, "--where", "id=2", "--append"))
            assert "warnings=0" in log and "append transaction committed" in log
            assert query(target, snapshot) == before
        else:
            assert "append refused" in log and "outside WHERE" in log, log
            assert "DELETE matching" not in log and "LOAD DATA" not in log, log
        print(f"self-reference ON DELETE {action}: parent append protected both rows", flush=True)
    cli.wait(cli.submit("warnings"))
    query(source, f"INSERT INTO {SCHEMA}.warnings VALUES (3,1,'source')")
    query(target, f"INSERT INTO {SCHEMA}.warnings VALUES (3,2,'outside')")
    snapshot = f"SELECT * FROM {SCHEMA}.warnings ORDER BY id"
    before = query(target, snapshot)
    log = cli.wait(cli.submit("warnings", "--where", "bucket=1", "--append"), "failed")
    assert "warnings=1" in log and "rolled back" in log and query(target, snapshot) == before, log
    print("ordinary InnoDB append still rolled back a LOAD warning without changing rows", flush=True)
    cli.idle()


def run(args, path):
    source_port, http_port, short_port = port(), port(), port()
    url = f"http://127.0.0.1:{http_port}"
    with ExitStack() as stack:
        source, src_sock = stack.enter_context(mysql(args.mysqld, path / "src", source_port))
        target, dst_sock = stack.enter_context(mysql(args.mysqld, path / "dst"))
        setup(source)
        serve_args = [sys.executable, __file__, "--serve", str(source_port)]
        server = stack.enter_context(child([*serve_args, str(http_port), "3600"], path / "rest.log", cwd=ROOT))

        def http_ready(address):
            try:
                with urllib.request.urlopen(address + "/health/live", timeout=1) as response:
                    return response.status == 200
            except OSError:
                return False

        eventually(lambda: http_ready(url))
        if args.p1_regressions:
            cli = CLI(args.cli, path / "home", url, dst_sock)
            verify_p1_regressions(cli, source, target)
            return
        verify_init(args.cli, path / "init-home")
        cli = CLI(args.cli, path / "home", url, dst_sock)
        verify_rest(url)
        verify_modes(cli, source, target)
        verify_failures(cli, source, target, url, dst_sock)
        verify_queue(cli, url, dst_sock)
        if args.ssh:
            verify_ssh(cli, url, dst_sock, path)
        if args.large:
            verify_large(cli, source, target, server, url)

        short_url = f"http://127.0.0.1:{short_port}"
        stack.enter_context(child([*serve_args, str(short_port), "0.3"], path / "timeout.log", cwd=ROOT))
        eventually(lambda: http_ready(short_url))
        with connect(src_sock) as blocker:
            query(blocker, f"LOCK TABLES {SCHEMA}.samples WRITE")
            try:
                try:
                    rest(short_url, "data", {"database_id": f"north_{SCHEMA}", "table": "samples"})
                except urllib.error.HTTPError as err:
                    assert err.code == 504, err.code
                else:
                    raise AssertionError("expected pre-header export timeout")
            finally:
                query(blocker, "UNLOCK TABLES")
        eventually(lambda: not query(source, "SELECT ID FROM information_schema.PROCESSLIST WHERE USER='sync_read'"))
        print("Export-specific timeout returned 504 and released its source connection", flush=True)


if __name__ == "__main__":
    if len(sys.argv) == 5 and sys.argv[1] == "--serve":
        serve(int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4]))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--cli", required=True, type=lambda value: str(Path(value).resolve()))
        parser.add_argument("--mysqld", default="mysqld")
        parser.add_argument("--large", action="store_true")
        parser.add_argument("--ssh", action="store_true", help="test isolated loopback OpenSSH session teardown")
        parser.add_argument("--p1-regressions", action="store_true", help="run only auto-increment and self-FK regressions")
        args = parser.parse_args()
        directory = Path(tempfile.mkdtemp(prefix="ib-sync-e2e-", dir="/tmp")).resolve()
        print(f"Evidence directory {directory}", flush=True)
        run(args, directory)
