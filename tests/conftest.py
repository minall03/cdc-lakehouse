import pytest
from cdclake.table import spark


@pytest.fixture(scope="session")
def sp():
    s = spark(2); yield s; s.stop()
