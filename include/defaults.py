from datetime import timedelta

from include.callbacks import notify_failure

# Shared by every DAG.
default_args = {
    "retries": 2,                                # 3 attempts in total
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=5),
    "on_failure_callback": notify_failure,       # runs after all retries fail
}
