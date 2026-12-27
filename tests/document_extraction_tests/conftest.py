import pytest

from utils.db_connection import DBConnection
from document_extraction.storage import ensure_schema


@pytest.fixture
def db_conn(tmp_path):
    DBConnection._instances = {}
    conn = DBConnection(str(tmp_path / "test.duckdb"))
    conn.connect()
    ensure_schema(conn)
    yield conn
    DBConnection._instances = {}
