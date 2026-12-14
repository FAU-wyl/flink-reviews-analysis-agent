"""Python binlog 评论增量事件源，不依赖 Flink/JAR。见 README.md。"""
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
    raise TypeError(f"不能序列化 {type(value).__name__}")


def print_event(event):
    """同步消费者：成功返回表示已接收，异常则不推进事务位点。"""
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
            raise RuntimeError("binlog 缺少字段名，请启用 binlog_row_metadata=FULL 后产生新的变更。")
    identity = json.dumps([source, log_file, log_pos, index], sort_keys=True)
    return {
        "event_id": hashlib.sha256(identity.encode()).hexdigest(),
        "operation": operation, "database": source["database"], "table": source["table"],
        "before": before, "after": after,
        "source_timestamp": datetime.fromtimestamp(timestamp, timezone.utc).isoformat(),
        "source": {**source, "binlog_file": log_file, "binlog_pos": log_pos, "row_index": index},
    }


def consume(stream, source, state_path, state, handler, event_types, max_rows=100000):
    """缓存行事件，InnoDB 提交后交付，所有回调成功后保存提交位点。"""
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
                    raise RuntimeError("单事务超过行数限制，停止且不推进该事务位点。")
                pending.append(build_event(operation, row, source, stream.log_file,
                                           stream.log_pos, index, event.timestamp))


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=get_mysql_host())
    parser.add_argument("--port", type=int, default=get_mysql_port())
    parser.add_argument("--username", default=get_mysql_user())
    parser.add_argument("--database", default=get_mysql_database())
    parser.add_argument("--table", default=get_mysql_comment_table(), help="真实评论表名")
    parser.add_argument("--list-tables", action="store_true")
    parser.add_argument("--server-id", type=int, default=get_binlog_server_id())
    parser.add_argument("--state-file", type=Path, help="自定义位点文件")
    parser.add_argument("--handler", help="同步回调，例如 review_agent:handle_event")
    args = parser.parse_args()
    if not args.table and not args.list_tables:
        parser.error("请提供 --table（或在 config_local.py 中配置 MYSQL_COMMENT_TABLE），或使用 --list-tables")
    if not 1 <= args.server_id <= 4294967295:
        parser.error("--server-id 必须在 1 到 4294967295 之间")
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
            raise RuntimeError("目标表不存在或不是 InnoDB。")
        cursor.execute("SHOW GLOBAL VARIABLES WHERE Variable_name IN "
                       "('log_bin','binlog_format','binlog_row_image','binlog_row_metadata','server_uuid')")
        variables = {key.lower(): value for key, value in cursor.fetchall()}
        for key, expected in (("log_bin", "ON"), ("binlog_format", "ROW"),
                              ("binlog_row_image", "FULL"), ("binlog_row_metadata", "FULL")):
            if variables.get(key, "").upper() != expected:
                raise RuntimeError(f"需要 MySQL 8.0 设置 {key}={expected}，请由管理员配置。")
        source["server_uuid"] = variables["server_uuid"]
        if args.state_file.exists():
            state = json.loads(args.state_file.read_text(encoding="utf-8"))
            if state.get("source") != source:
                raise RuntimeError("位点文件不属于当前表或 MySQL 实例，请使用独立文件。")
        else:
            try:
                cursor.execute("SHOW BINARY LOG STATUS")
            except Exception as exc:
                if not exc.args or exc.args[0] != 1064:
                    raise
                cursor.execute("SHOW MASTER STATUS")
            status = cursor.fetchone()
            if not status:
                raise RuntimeError("无法获取 binlog 起点")
            state = {"source": source, "log_file": status[0], "log_pos": status[1]}
            save_state(args.state_file, state)
        cursor.execute("SHOW BINARY LOGS")
        if state["log_file"] not in {row[0] for row in cursor.fetchall()}:
            raise RuntimeError("保存的 binlog 已被清理，无法无损续读；需重新同步后使用新位点。")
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
            raise TypeError("--handler 需要同步函数，并在处理/持久化成功后返回")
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
    LOG.info("订阅 %s.%s，自 %s:%s 续读；位点 %s", args.database, args.table,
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
        LOG.info("已停止；下次从已确认的事务位点续读。")
