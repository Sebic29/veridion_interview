
import os
from datetime import timedelta

PROJECT_ROOT    = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR        = os.path.join(PROJECT_ROOT, "data")
INPUT_PATH      = os.path.join(DATA_DIR, "veridion_product_deduplication_challenge.snappy.parquet")
INTERMEDIATE_DIR = os.path.join(DATA_DIR, "intermediate")
OUTPUT_BASE_DIR = os.path.join(DATA_DIR, "output")  
QUALITY_REPORT_NAME = "quality_report.json"
SNAPSHOT_NAME       = "pre_pipeline_snapshot.json"
RUN_TS_FORMAT       = "%Y-%m-%d_%H-%M"   

# Leave empty to disable Slack notifications — the pipeline will not fail.
SLACK_WEBHOOK_URL = ""   # e.g. "https://hooks.slack.com/services/XXX/YYY/ZZZ"
SLACK_CHANNEL     = ""   # e.g. "#data-alerts"

SIMILARITY_THRESHOLD    = 0.87
BRAND_NULL_RATE_MAX     = 0.55   # fail DAG 1 if brand nulls exceed this after cleaning
N_ENCODING_CHUNKS       = 8      # parallel encoding partitions — tune to available CPU cores

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,   
    "email_on_retry":   False,
}
