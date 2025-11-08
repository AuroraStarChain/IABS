import json
import os
import tempfile
import pytest
from unittest.mock import patch, MagicMock
import create_db_track_qldb.app as app


@pytest.fixture(autouse=True)
def setup_offline_file(monkeypatch):
    # Força modo offline
    monkeypatch.setattr(app, "OFFLINE_MODE", True)

    # Usa arquivo temporário
    tmpfile = tempfile.NamedTemporaryFile(delete=False)
    tmpfile.close()
    monkeypatch.setattr(app, "LOCAL_FILE", tmpfile.name)

    yield
    os.remove(tmpfile.name)


def test_insert_and_query_offline():
    app.ensure_ledger_and_table()
    doc = app.insert_trace("actor1", "operation1", {"foo": "bar"})
    assert doc["actor"] == "actor1"

    results = app.query_trace(doc["trace_id"])
    assert len(results) == 1
    assert results[0]["trace_id"] == doc["trace_id"]


def test_update_offline():
    doc = app.insert_trace("actor2", "op", {"old": "data"})
    ok = app.update_trace(doc["trace_id"], {"new": "data"})
    assert ok
    results = app.query_trace(doc["trace_id"])
    assert results[0]["details"]["new"] == "data"


def test_delete_offline():
    doc = app.insert_trace("actor3", "op", {"foo": "bar"})
    ok = app.delete_trace(doc["trace_id"])
    assert ok
    results = app.query_trace(doc["trace_id"])
    assert results == []


def test_lambda_insert_offline():
    event = {
        "action": "insert",
        "actor": "Tester",
        "operation": "Op",
        "details": {"doc": "info"}
    }
    resp = app.lambda_handler(event, None)
    assert resp["statusCode"] == 200
    body = json.loads(resp["body"])
    assert body["actor"] == "Tester"


def test_lambda_invalid_action():
    resp = app.lambda_handler({"action": "unknown"}, None)
    assert resp["statusCode"] == 400


# ---------------- MOCK QLDB TESTS ----------------
@pytest.fixture
def mock_driver_and_client(monkeypatch):
    monkeypatch.setattr(app, "OFFLINE_MODE", False)
    mock_client = MagicMock()
    mock_driver = MagicMock()

    monkeypatch.setattr(app, "qldb_client", mock_client)
    monkeypatch.setattr(app, "driver", mock_driver)

    executor_mock = MagicMock()
    executor_mock.execute_statement.return_value = [{"mock": "result"}]
    mock_driver.execute_lambda.return_value = executor_mock  # Mock the execute_lambda method

    yield mock_client, mock_driver, executor_mock           