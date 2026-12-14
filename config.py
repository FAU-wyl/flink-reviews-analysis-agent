"""Shared project configuration (safe for GitHub; no hardcoded model names or passwords).

All runtime settings are managed through configuration files (no environment variables):
1. Copy config_local.example.py to config_local.py (gitignored) and fill in your local
   Ollama model names, MySQL password, and any overrides.
2. Any setting omitted from config_local.py falls back to the defaults defined here.
"""

try:
    import config_local as _local
except ImportError:
    _local = None

# ----------------------------------------------------------------------
# Ollama LLM settings (model names must be set in config_local.py)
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
# Agent routing and source column settings
# ----------------------------------------------------------------------
FAST_CONFIDENCE_THRESHOLD = 0.8
COMMENT_ID_COLUMN = None
COMMENT_TEXT_COLUMN = None
COMMENT_USER_COLUMN = "user_id"
COMMENT_SKU_COLUMN = "sku_id"

# ----------------------------------------------------------------------
# MySQL connection and table settings (password must be set in config_local.py)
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
    raise ValueError(f"Invalid boolean configuration value: {value!r}")


def get_ollama_base_url():
    return str(_read_setting("OLLAMA_BASE_URL", OLLAMA_BASE_URL)).strip()


def get_fast_model():
    for key in ("OLLAMA_FAST_MODEL", "OLLAMA_MODEL"):
        model = _clean_secret_or_model(_read_setting(key))
        if model:
            return model
    raise RuntimeError(
        "Fast model is not configured: copy config_local.example.py to config_local.py "
        "and set OLLAMA_FAST_MODEL."
    )


def get_deep_model():
    model = _clean_secret_or_model(_read_setting("OLLAMA_DEEP_MODEL"))
    if model:
        return model
    raise RuntimeError(
        "Deep model is not configured: copy config_local.example.py to config_local.py "
        "and set OLLAMA_DEEP_MODEL."
    )


def get_ollama_temperature():
    return float(_read_setting("OLLAMA_TEMPERATURE", OLLAMA_TEMPERATURE))


def get_ollama_think():
    return _parse_bool(_read_setting("OLLAMA_THINK", OLLAMA_THINK))


def get_ollama_num_ctx():
    value = int(_read_setting("OLLAMA_NUM_CTX", OLLAMA_NUM_CTX))
    if value <= 0:
        raise ValueError("OLLAMA_NUM_CTX must be a positive integer")
    return value


def get_ollama_request_timeout():
    value = float(_read_setting("OLLAMA_REQUEST_TIMEOUT", OLLAMA_REQUEST_TIMEOUT))
    if value <= 0:
        raise ValueError("OLLAMA_REQUEST_TIMEOUT must be a positive number")
    return value


def get_fast_confidence_threshold():
    threshold = float(_read_setting("FAST_CONFIDENCE_THRESHOLD", FAST_CONFIDENCE_THRESHOLD))
    if not 0 <= threshold <= 1:
        raise ValueError("FAST_CONFIDENCE_THRESHOLD must be between 0 and 1")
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
        "MySQL password is not configured: copy config_local.example.py to config_local.py "
        "and set MYSQL_PASSWORD."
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
