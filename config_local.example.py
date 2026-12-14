"""Local runtime configuration template.

Copy this file to config_local.py (gitignored) and fill in your local Ollama
model names and MySQL credentials.
"""

# Ollama LLM settings (enter model names installed in your local Ollama instance)
OLLAMA_BASE_URL = "http://localhost:11434"
OLLAMA_FAST_MODEL = "<your-fast-ollama-model>"
OLLAMA_DEEP_MODEL = "<your-deep-ollama-model>"
OLLAMA_TEMPERATURE = 0.0
# For thinking-only models (e.g., Qwen3-Thinking), set True and temperature=0.6
OLLAMA_THINK = False
OLLAMA_NUM_CTX = 4096
OLLAMA_REQUEST_TIMEOUT = 300.0

# Agent routing and source column settings
FAST_CONFIDENCE_THRESHOLD = 0.8
COMMENT_ID_COLUMN = "comment_id"
COMMENT_TEXT_COLUMN = "comment_text"
COMMENT_USER_COLUMN = "user_name"
COMMENT_SKU_COLUMN = "product_id"

# MySQL connection and table settings
MYSQL_HOST = "localhost"
MYSQL_PORT = 3306
MYSQL_USER = "flink-agent"
MYSQL_PASSWORD = "<your-mysql-password>"
MYSQL_DATABASE = "ecommerce_demo"
MYSQL_COMMENT_TABLE = "ecommerce_comments"
MYSQL_PRODUCTS_TABLE = "products"
MYSQL_CATEGORY_LABELS_TABLE = "category_labels"
MYSQL_RESULT_TABLE = "comment_analysis_result"
BINLOG_SERVER_ID = 5401
