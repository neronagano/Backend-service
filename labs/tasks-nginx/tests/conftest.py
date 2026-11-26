import httpx
import pytest

from api.app import create_app


TASKS_URL = "/api/tasks"


def open_client(db_path):
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(db_path)),
        base_url="http://test",
    )


def list_items(response):
    assert response.status_code == 200, response.text
    body = response.json()
    return body["items"] if isinstance(body, dict) else body


def assert_error(response, status):
    assert response.status_code == status, response.text
    body = response.json()
    assert set(body) == {"error"}
    assert type(body["error"]) is str and body["error"].strip()


async def add_task(client, title, completed=False):
    response = await client.post(TASKS_URL, json={"title": title, "completed": completed})
    assert response.status_code == 201, response.text
    return response.json()


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "tasks.sqlite3"


@pytest.fixture
async def client(db_path):
    async with open_client(db_path) as session:
        yield session
