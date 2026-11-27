"""Shared Spark fixture (one local session for the whole test run; Parquet so no internet is needed)."""
import shutil

import pytest

from src.config import Settings


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    if not shutil.which("java"):
        pytest.skip("Java not installed - Spark tests skipped (install JDK 17)")
    from src.utilities.spark_session import get_spark
    settings = Settings(output_dir=tmp_path_factory.mktemp("spark_session"), storage_format="parquet")
    session, _ = get_spark(settings)
    yield session
    session.stop()
