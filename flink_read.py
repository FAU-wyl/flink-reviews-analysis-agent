"""Python MySQL binlog incremental event source without Flink/JAR dependencies. See README.md."""
import argparse
import base64
import hashlib
import importlib
import inspect
import json
import logging
import os
import tempfile
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from config import (
    get_binlog_server_id,
    get_mysql_comment_table,
    get_mysql_database,
    get_mysql_host,
    get_mysql_password,
    get_mysql_port,
    get_mysql_user,
)

LOG = logging.getLogger(__name__)


def json_default(value):
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    if isinstance(value, (Decimal, timedelta)):
        return str(value)
    if isinstance(value, bytes):
        return {"encoding": "base64", "data": base64.b64encode(value).decode("ascii")}
    if isinstance(value, set):
        return sorted(value)
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def print_event(event):
    """Synchronous consumer: returning normally acknowledges receipt; raising keeps the checkpoint."""
    print(json.dumps(event, ensure_ascii=False, default=json_default), flush=True)


def save_state(path, state):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=path.name + ".", delete=False) as handle:
            temporary = handle.name
            json.dump(state, handle, ensure_ascii=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        if temporary and os.path.exists(temporary):
            os.unlink(temporary)


def build_event(operation, row, source, log_file, log_pos, index, timestamp):
    before = row.get("before_values") if operation == "update" else (
        row.get("values") if operation == "delete" else None)
    after = row.get("after_values") if operation == "update" else (
        row.get("values") if operation == "insert" else None)
    for values in (before, after):
        if values is not None and any(str(key).startswith("UNKNOWN_COL") for key in values):
            raise RuntimeError(
                "Binlog event is missing column names; enable binlog_row_metadata=FULL "
                "and generate new changes."
            )
    identity = json.dumps([source, log_file, log_pos, index], sort_keys=True)
    return {
        "event_id": hashlib.sha256(identity.encode()).hexdigest(),
        "operation": operation, "database": source["database"], "table": source["table"],
        "before": before, "after": after,
        "source_timestamp": datetime.fromtimestamp(timestamp, timezone.utc).isoformat(),
        "source": {**source, "binlog_file": log_file, "binlog_pos": log_pos, "row_index": index},
    }


def consume(stream, source, state_path, state, handler, event_types, max_rows=100000):
    """Buffer row events per transaction, deliver on InnoDB commit, and checkpoint on success."""
    write_type, update_type, delete_type, commit_type = event_types
    pending = []
    for event in stream:
        if isinstance(event, commit_type):
            for item in pending:
                handler(item)
            next_state = {**state, "log_file": stream.log_file, "log_pos": stream.log_pos}
            save_state(state_path, next_state)
            state = next_state
            pending.clear()
        elif isinstance(event, (write_type, update_type, delete_type)):
            if event.schema != source["database"] or event.table != source["table"]:
                continue
            operation = ("insert" if isinstance(event, write_type) else
                         "update" if isinstance(event, update_type) else "delete")
            for index, row in enumerate(event.rows):
                if len(pending) >= max_rows:
                    raise RuntimeError(
                        "Single transaction exceeded row limit; stopping without advancing checkpoint."
                    )
                pending.append(build_event(operation, row, source, stream.log_file,
                                           stream.log_pos, index, event.timestamp))


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=get_mysql_host())
    parser.add_argument("--port", type=int, default=get_mysql_port())
    parser.add_argument("--username", default=get_mysql_user())
    parser.add_argument("--database", default=get_mysql_database())
    parser.add_argument("--table", default=get_mysql_comment_table(), help="Source review table name")
    parser.add_argument("--list-tables", action="store_true")
    parser.add_argument("--server-id", type=int, default=get_binlog_server_id())
    parser.add_argument("--state-file", type=Path, help="Custom checkpoint state file path")
    parser.add_argument("--handler", help="Synchronous callback, e.g. flink_analysis_agent:handle_event")
    args = parser.parse_args()
    if not args.table and not args.list_tables:
        parser.error("Provide --table (or configure MYSQL_COMMENT_TABLE in config_local.py), or use --list-tables")
    if not 1 <= args.server_id <= 4294967295:
        parser.error("--server-id must be between 1 and 4294967295")
    return args


def prepare(connection, args, source):
    with connection.cursor() as cursor:
        cursor.execute("SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES "
                       "WHERE TABLE_SCHEMA=%s AND TABLE_TYPE='BASE TABLE'", (args.database,))
        tables = dict(cursor.fetchall())
        if args.list_tables:
            print("\n".join(sorted(tables)))
            return None
        if (tables.get(args.table) or "").upper() != "INNODB":
            raise RuntimeError("Target table does not exist or is not InnoDB.")
        cursor.execute("SHOW GLOBAL VARIABLES WHERE Variable_name IN "
                       "('log_bin','binlog_format','binlog_row_image','binlog_row_metadata','server_uuid')")
        variables = {key.lower(): value for key, value in cursor.fetchall()}
        for key, expected in (("log_bin", "ON"), ("binlog_format", "ROW"),
                              ("binlog_row_image", "FULL"), ("binlog_row_metadata", "FULL")):
            if variables.get(key, "").upper() != expected:
                raise RuntimeError(f"MySQL 8.0 requires {key}={expected}; please configure the server.")
        source["server_uuid"] = variables["server_uuid"]
        if args.state_file.exists():
            state = json.loads(args.state_file.read_text(encoding="utf-8"))
            if state.get("source") != source:
                raise RuntimeError("Checkpoint file does not match current table or MySQL instance; use a separate file.")
        else:
            try:
                cursor.execute("SHOW BINARY LOG STATUS")
            except Exception as exc:
                if not exc.args or exc.args[0] != 1064:
                    raise
                cursor.execute("SHOW MASTER STATUS")
            status = cursor.fetchone()
            if not status:
                raise RuntimeError("Unable to obtain initial binlog position.")
            state = {"source": source, "log_file": status[0], "log_pos": status[1]}
            save_state(args.state_file, state)
        cursor.execute("SHOW BINARY LOGS")
        if state["log_file"] not in {row[0] for row in cursor.fetchall()}:
            raise RuntimeError("Saved binlog file has been purged; resync and start with a new checkpoint.")
        return state


def main():
    args = parse_args()
    import pymysql
    from pymysqlreplication import BinLogStreamReader
    from pymysqlreplication.event import XidEvent
    from pymysqlreplication.row_event import WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent

    handler = print_event
    if args.handler:
        module, name = args.handler.split(":", 1)
        handler = getattr(importlib.import_module(module), name)
        if not callable(handler) or inspect.iscoroutinefunction(handler):
            raise TypeError("--handler must be a synchronous callable that returns after persistence succeeds")
    source = {"host": args.host, "port": args.port,
              "database": args.database, "table": args.table}
    if args.state_file is None:
        token = hashlib.sha256(json.dumps(source, sort_keys=True).encode()).hexdigest()[:16]
        args.state_file = Path(__file__).parent / ".binlog-state" / f"{token}.json"
    settings = {"host": args.host, "port": args.port, "user": args.username,
                "password": get_mysql_password(), "charset": "utf8mb4",
                "connect_timeout": 10}
    with pymysql.connect(**settings) as connection:
        state = prepare(connection, args, source)
    if state is None:
        return
    types = (WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent, XidEvent)
    stream = BinLogStreamReader(
        connection_settings=settings, server_id=args.server_id,
        only_schemas=[args.database], only_tables=[args.table], only_events=list(types),
        log_file=state["log_file"], log_pos=state["log_pos"], resume_stream=True,
        blocking=True, slave_heartbeat=10, enable_logging=False,
    )
    LOG.info("Subscribed to %s.%s, resuming from %s:%s; checkpoint %s", args.database, args.table,
             state["log_file"], state["log_pos"], args.state_file)
    try:
        consume(stream, source, args.state_file, state, handler, types)
    finally:
        stream.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    try:
        main()
    except KeyboardInterrupt:
        LOG.info("Stopped; next run will resume from the last acknowledged transaction checkpoint.")
