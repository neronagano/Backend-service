from conftest import TASKS_URL, add_task, list_items


async def get_stats(client):
    response = await client.get(f"{TASKS_URL}/stats")
    assert response.status_code == 200, response.text
    return response.json()


async def test_empty_stats_are_zero(client):
    assert await get_stats(client) == {
        "total": 0, "completed": 0, "active": 0, "completion_percent": 0,
    }


async def test_stats_count_all_tasks_and_follow_modifications(client):
    await add_task(client, "Подготовить отчёт", completed=True)
    await add_task(client, "Проверить отчёт", completed=True)
    active = await add_task(client, "Отправить отчёт")
    await add_task(client, "Решить задачу")
    await add_task(client, "Посмотреть расписание")

    query = {"q": "отчёт", "status": "active", "page": 2, "limit": 1}
    assert list_items(await client.get(TASKS_URL, params=query)) == []
    assert await get_stats(client) == {
        "total": 5, "completed": 2, "active": 3, "completion_percent": 40,
    }

    changed = await client.patch(f"{TASKS_URL}/{active['id']}", json={"completed": True})
    assert changed.status_code == 200
    assert await get_stats(client) == {
        "total": 5, "completed": 3, "active": 2, "completion_percent": 60,
    }

    deleted = await client.delete(f"{TASKS_URL}/{active['id']}")
    assert deleted.status_code == 204
    assert await get_stats(client) == {
        "total": 4, "completed": 2, "active": 2, "completion_percent": 50,
    }


async def test_completion_percent_rounds_half_up(client):
    await add_task(client, "Выполнено", completed=True)
    for number in range(1, 8):
        await add_task(client, f"Осталось {number}")
    assert await get_stats(client) == {
        "total": 8, "completed": 1, "active": 7, "completion_percent": 13,
    }
