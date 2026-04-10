"""
checkpoint_manager.py + snowflake_sink.py
-----------------------------------------
Checkpoint path management and Snowflake foreachBatch sink helper.

Author: Sudheer Sadhu
"""

import os


class CheckpointManager:
    """
    Manages Spark streaming checkpoint paths.
    Centralizes checkpoint location so all jobs use consistent S3 paths.
    """

    def __init__(self, base_path: str | None = None):
        self.base = base_path or os.environ.get(
            "CHECKPOINT_BASE", "s3a://your-data-bucket/spark-checkpoints"
        )

    def path(self, job_name: str) -> str:
        """Return checkpoint path for a named job/stream."""
        return f"{self.base}/{job_name}"

    def reset(self, job_name: str) -> None:
        """
        Delete checkpoint to force full reprocess from beginning.
        Use with caution in production — causes re-read from earliest offset.
        """
        import subprocess
        checkpoint_path = self.path(job_name)
        print(f"[WARNING] Deleting checkpoint: {checkpoint_path}")
        subprocess.run(["aws", "s3", "rm", "--recursive", checkpoint_path], check=True)
