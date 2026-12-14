"""项目通用配置文件（可安全上传至 GitHub，不含硬编码模型版本与密码）。

所有运行参数统一通过配置文件管理（不读取环境变量）：
1. 请复制 config_local.example.py 为 config_local.py（已加入 .gitignore），填入本机
   Ollama 模型名、MySQL 密码及其他需要覆盖的参数。
2. 未在 config_local.py 中覆盖的通用项，将使用本文件中的默认值。
"""

try:
    import config_local as _local
except ImportError:
    _local = None

# ----------------------------------------------------------------------
# Ollama LLM 配置（模型名须在 config_local.py 中指定）
# ----------------------------------------------------------------------
OLLAMA_CONNECTION_NAME = "ollama_conn"
OLLAMA_BASE_URL = "http://localhost:11434"
OLLAMA_FAST_MODEL = None
OLLAMA_DEEP_MODEL = None
OLLAMA_TEMPERATURE = 0.0
OLLAMA_THINK = False
OLLAMA_NUM_CTX = 4096
OLLAMA_REQUEST_TIMEOUT = 300.0

# ----------------------------------------------------------------------
# Agent 路由与源表字段配置
# ----------------------------------------------------------------------
FAST_CONFIDENCE_THRESHOLD = 0.8
COMMENT_ID_COLUMN = None
COMMENT_TEXT_COLUMN = None
COMMENT_USER_COLUMN = "user_id"
COMMENT_SKU_COLUMN = "sku_id"

# ----------------------------------------------------------------------
# MySQL 连接与表名配置（密码须在 config_local.py 中指定）
# ----------------------------------------------------------------------
MYSQL_HOST = "localhost"
MYSQL_PORT = 3306
MYSQL_USER = "flink-agent"
MYSQL_PASSWORD = None
MYSQL_DATABASE = "ecommerce_demo"
MYSQL_COMMENT_TABLE = "ecommerce_comments"
MYSQL_PRODUCTS_TABLE = "products"
MYSQL_CATEGORY_LABELS_TABLE = "category_labels"
MYSQL_RESULT_TABLE = "comment_analysis_result"
BINLOG_SERVER_ID = 5401


def _read_setting(name, default=None):
    if _local is not None and hasattr(_local, name):
        value = getattr(_local, name)
        if value is not None:
            return value
    value = globals().get(name, default)
    return default if value is None else value


def _clean_secret_or_model(value):
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or (text.startswith("<") and text.endswith(">")):
        return None
    return text


def _parse_bool(value):
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in ("1", "true", "yes", "on"):
            return True
        if lowered in ("0", "false", "no", "off"):
            return False
    raise ValueError(f"不合法的布尔配置值：{value!r}")


def get_ollama_base_url():
    return str(_read_setting("OLLAMA_BASE_URL", OLLAMA_BASE_URL)).strip()


def get_fast_model():
    for key in ("OLLAMA_FAST_MODEL", "OLLAMA_MODEL"):
        model = _clean_secret_or_model(_read_setting(key))
        if model:
            return model
    raise RuntimeError(
        "未配置 Fast 模型：请复制 config_local.example.py 为 config_local.py，"
        "并填写 OLLAMA_FAST_MODEL。"
    )


def get_deep_model():
    model = _clean_secret_or_model(_read_setting("OLLAMA_DEEP_MODEL"))
    if model:
        return model
    raise RuntimeError(
        "未配置 Deep 模型：请复制 config_local.example.py 为 config_local.py，"
        "并填写 OLLAMA_DEEP_MODEL。"
    )


def get_ollama_temperature():
    return float(_read_setting("OLLAMA_TEMPERATURE", OLLAMA_TEMPERATURE))


def get_ollama_think():
    return _parse_bool(_read_setting("OLLAMA_THINK", OLLAMA_THINK))


def get_ollama_num_ctx():
    value = int(_read_setting("OLLAMA_NUM_CTX", OLLAMA_NUM_CTX))
    if value <= 0:
        raise ValueError("OLLAMA_NUM_CTX 必须为正整数")
    return value


def get_ollama_request_timeout():
    value = float(_read_setting("OLLAMA_REQUEST_TIMEOUT", OLLAMA_REQUEST_TIMEOUT))
    if value <= 0:
        raise ValueError("OLLAMA_REQUEST_TIMEOUT 必须为正数")
    return value


def get_fast_confidence_threshold():
    threshold = float(_read_setting("FAST_CONFIDENCE_THRESHOLD", FAST_CONFIDENCE_THRESHOLD))
    if not 0 <= threshold <= 1:
        raise ValueError("FAST_CONFIDENCE_THRESHOLD 必须在 0 到 1 之间")
    return threshold


def get_comment_id_column():
    value = _read_setting("COMMENT_ID_COLUMN")
    return value.strip() if isinstance(value, str) and value.strip() else None


def get_comment_text_column():
    value = _read_setting("COMMENT_TEXT_COLUMN")
    return value.strip() if isinstance(value, str) and value.strip() else None


def get_comment_user_column():
    value = _read_setting("COMMENT_USER_COLUMN", COMMENT_USER_COLUMN)
    return value.strip() if isinstance(value, str) and value.strip() else COMMENT_USER_COLUMN


def get_comment_sku_column():
    value = _read_setting("COMMENT_SKU_COLUMN", COMMENT_SKU_COLUMN)
    return value.strip() if isinstance(value, str) and value.strip() else COMMENT_SKU_COLUMN


def get_mysql_host():
    return str(_read_setting("MYSQL_HOST", MYSQL_HOST)).strip()


def get_mysql_port():
    return int(_read_setting("MYSQL_PORT", MYSQL_PORT))


def get_mysql_user():
    return str(_read_setting("MYSQL_USER", MYSQL_USER)).strip()


def get_mysql_password():
    password = _clean_secret_or_model(_read_setting("MYSQL_PASSWORD"))
    if password:
        return password
    raise RuntimeError(
        "未配置 MySQL 密码：请复制 config_local.example.py 为 config_local.py，"
        "并填写 MYSQL_PASSWORD。"
    )


def get_mysql_database():
    return str(_read_setting("MYSQL_DATABASE", MYSQL_DATABASE)).strip()


def get_mysql_comment_table():
    return str(_read_setting("MYSQL_COMMENT_TABLE", MYSQL_COMMENT_TABLE)).strip()


def get_mysql_products_table():
    return str(_read_setting("MYSQL_PRODUCTS_TABLE", MYSQL_PRODUCTS_TABLE)).strip()


def get_mysql_category_labels_table():
    return str(_read_setting("MYSQL_CATEGORY_LABELS_TABLE", MYSQL_CATEGORY_LABELS_TABLE)).strip()


def get_mysql_result_table():
    return str(_read_setting("MYSQL_RESULT_TABLE", MYSQL_RESULT_TABLE)).strip()


def get_binlog_server_id():
    return int(_read_setting("BINLOG_SERVER_ID", BINLOG_SERVER_ID))
