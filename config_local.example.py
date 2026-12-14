"""本地运行配置示例。

请将本文件复制为 config_local.py（已加入 .gitignore），并按实际环境修改其中的模型名与数据库凭据。
"""

# Ollama LLM 配置（请填入本机 Ollama 已安装的模型名称）
OLLAMA_BASE_URL = "http://localhost:11434"
OLLAMA_FAST_MODEL = "<your-fast-ollama-model>"
OLLAMA_DEEP_MODEL = "<your-deep-ollama-model>"
OLLAMA_TEMPERATURE = 0.0
# 如使用纯 Thinking 模型（如 Qwen3-Thinking），建议设为 True 并将 temperature 调至 0.6
OLLAMA_THINK = False
OLLAMA_NUM_CTX = 4096
OLLAMA_REQUEST_TIMEOUT = 300.0

# Agent 路由与源表字段配置
FAST_CONFIDENCE_THRESHOLD = 0.8
COMMENT_ID_COLUMN = "comment_id"
COMMENT_TEXT_COLUMN = "comment_text"
COMMENT_USER_COLUMN = "user_name"
COMMENT_SKU_COLUMN = "product_id"

# MySQL 连接与表名配置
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
