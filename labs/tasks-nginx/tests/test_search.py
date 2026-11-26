import sqlite3
from contextlib import closing

import pytest

from conftest import TASKS_URL, add_task, assert_error, list_items


async def test_search_and_status_are_combined_and_search_is_case_insensitive(client):
    active = await add_task(client, "Подготовить отчёт")
    completed = await add_task(client, "Отчёт за октябрь", completed=True)
    other = await add_task(client, "Прочитать статью")

    async def query(**params):
        return list_items(await client.get(TASKS_URL, params=params))

    assert await query(q="  ОТЧЁТ \t", status="active") == [active]
    assert await query(q="отчёт", status="completed") == [completed]
    assert {task["id"] for task in await query(q="ОТЧЁТ")} == {active["id"], completed["id"]}
    assert await query(q="нет совпадений", status="all") == []
    assert await query(q=" \t ", status="all") == [other, completed, active]


async def test_search_treats_punctuation_as_plain_substrings(client):
    literal = await add_task(client, "Готовность 50%_ и 'цитата'")
    await add_task(client, "Готовность 500 без цитаты")
    for query in ("50%_", "'ЦИТАТА'"):
        assert list_items(await client.get(TASKS_URL, params={"q": query})) == [literal]


@pytest.mark.parametrize("status", ["", "finished", "ACTIVE"])
async def test_invalid_status_uses_400_error_format(client, status):
    assert_error(await client.get(TASKS_URL, params={"status": status}), 400)


async def test_sort_prefers_created_time_and_uses_id_for_timestamp_ties(client, db_path):
    first = await add_task(client, "Меньший id с новой датой")
    second = await add_task(client, "Больший id с той же датой")
    third = await add_task(client, "Самый большой id со старой датой")

    with closing(sqlite3.connect(db_path)) as connection, connection:
        connection.executemany(
            "UPDATE tasks SET created_at = ? WHERE id = ?",
            [
                ("2026-11-25T10:00:00+00:00", first["id"]),
                ("2026-11-25T10:00:00+00:00", second["id"]),
                ("2026-11-24T10:00:00+00:00", third["id"]),
            ],
        )

    tasks = list_items(await client.get(TASKS_URL))
    assert [task["id"] for task in tasks] == [second["id"], first["id"], third["id"]]
