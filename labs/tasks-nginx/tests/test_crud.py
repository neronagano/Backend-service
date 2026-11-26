import asyncio
from datetime import datetime

import pytest

from conftest import TASKS_URL, assert_error, list_items, open_client


async def test_health_and_empty_list(client):
    health = await client.get("/apihealth")
    assert health.status_code == 200
    assert health.json() == {"status": "ok"}
    assert list_items(await client.get(TASKS_URL)) == []


async def test_app_does_not_serve_static_page(client):
    assert (await client.get("/")).status_code == 404


async def test_create_edit_complete_and_delete_persist_across_app_instances(db_path):
    async with open_client(db_path) as first:
        created = await first.post(TASKS_URL, json={"title": "  Подготовить отчёт  "})
        assert created.status_code == 201
        task = created.json()
        assert set(task) == {"id", "title", "completed", "created_at"}
        assert type(task["id"]) is int and task["id"] > 0
        assert task["title"] == "Подготовить отчёт"
        assert task["completed"] is False
        datetime.fromisoformat(task["created_at"])

    url = f"{TASKS_URL}/{task['id']}"
    async with open_client(db_path) as second:
        assert list_items(await second.get(TASKS_URL)) == [task]

        renamed = await second.patch(url, json={"title": "  Исправить отчёт "})
        assert renamed.status_code == 200
        after_rename = {**task, "title": "Исправить отчёт"}
        assert renamed.json() == after_rename

        completed = await second.patch(url, json={"completed": True})
        assert completed.status_code == 200
        assert completed.json() == {**after_rename, "completed": True}

    async with open_client(db_path) as third:
        assert list_items(await third.get(TASKS_URL)) == [completed.json()]
        deleted = await third.delete(url)
        assert deleted.status_code == 204
        assert deleted.content == b""

    async with open_client(db_path) as fourth:
        assert list_items(await fourth.get(TASKS_URL)) == []
        assert_error(await fourth.delete(url), 404)
        assert_error(await fourth.patch(url, json={"completed": False}), 404)


@pytest.mark.parametrize("payload", [
    {},
    {"title": ""},
    {"title": " \t "},
    {"title": "я" * 201},
    {"title": "\x00Задача"},
    {"title": 123},
    {"title": "Задача", "completed": "true"},
    {"title": "Задача", "completed": 1},
    {"title": "Задача", "completed": None},
])
async def test_invalid_creation_returns_400(client, payload):
    assert_error(await client.post(TASKS_URL, json=payload), 400)
    assert list_items(await client.get(TASKS_URL)) == []


@pytest.mark.parametrize("payload", [
    {},
    {"title": None},
    {"title": "\x00Задача"},
    {"title": " "},
    {"completed": None},
    {"completed": "false"},
    {"completed": 0},
    {"title": "  " + ("я" * 201), "completed": True},
])
async def test_invalid_patch_leaves_original_task(client, payload):
    created = await client.post(TASKS_URL, json={"title": "Начальная задача"})
    assert created.status_code == 201
    task = created.json()
    assert_error(await client.patch(f"{TASKS_URL}/{task['id']}", json=payload), 400)
    assert list_items(await client.get(TASKS_URL)) == [task]


async def test_title_limit_is_checked_after_trimming(client):
    title = "я" * 200
    created = await client.post(TASKS_URL, json={"title": f"  {title}  ", "completed": True})
    assert created.status_code == 201
    assert created.json()["title"] == title
    assert created.json()["completed"] is True


async def test_concurrent_creations_generate_distinct_ids(client):
    responses = await asyncio.gather(*[
        client.post(TASKS_URL, json={"title": f"Задача {number}"})
        for number in range(12)
    ])
    assert all(response.status_code == 201 for response in responses)
    assert len({response.json()["id"] for response in responses}) == 12


async def test_malformed_body_uses_the_same_error_format(client):
    response = await client.post(
        TASKS_URL,
        content='{"title":',
        headers={"Content-Type": "application/json"},
    )
    assert_error(response, 400)
