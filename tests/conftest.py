import pytest
from fastapi.testclient import TestClient

from app.main import create_app


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / "restore-test.db")


@pytest.fixture
def app(db_path):
    return create_app(db_path, resume_stale=False)


@pytest.fixture
def client(app):
    with TestClient(app) as c:
        yield c
