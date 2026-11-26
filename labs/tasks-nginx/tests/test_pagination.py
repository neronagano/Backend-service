import pytest

from conftest import TASKS_URL, add_task, assert_error


def page_data(response):
    assert response.status_code == 200, response.text
    data = response.json()
    assert set(data) == {"items", "page", "limit", "total", "total_pages"}
    return data


async def test_empty_list_default_pagination(client):
    assert page_data(await client.get(TASKS_URL)) == {
        "items": [], "page": 1, "limit": 10, "total": 0, "total_pages": 0,
    }


async def test_twenty_three_tasks_are_sorted_and_split_10_10_3(client):
    created = [await add_task(client, f"Задача {number}") for number in range(1, 24)]
    expected = list(reversed(created))

    for page, size in ((1, 10), (2, 10), (3, 3), (4, 0)):
        data = page_data(await client.get(TASKS_URL, params={"page": page, "limit": 10}))
        assert (data["page"], data["limit"], data["total"], data["total_pages"]) == (page, 10, 23, 3)
        assert len(data["items"]) == size
        assert data["items"] == expected[(page - 1) * 10:page * 10]


async def test_total_counts_filtered_matches_and_empty_late_page(client):
    first = await add_task(client, "Отчёт за первый месяц")
    second = await add_task(client, "Отчёт за второй месяц")
    await add_task(client, "Годовой отчёт", completed=True)
    await add_task(client, "Купить бумагу")

    params = {"q": " ОТЧЁТ ", "status": "active", "limit": 1}
    for page, items in ((1, [second]), (2, [first]), (3, [])):
        data = page_data(await client.get(TASKS_URL, params={**params, "page": page}))
        assert data == {"items": items, "page": page, "limit": 1, "total": 2, "total_pages": 2}


@pytest.mark.parametrize("params", [
    {"page": 0}, {"page": -1}, {"page": "1.5"}, {"page": ""}, {"page": "два"},
    {"limit": 0}, {"limit": 51}, {"limit": "1.5"}, {"limit": ""},
])
async def test_invalid_pagination_uses_400_error_format(client, params):
    assert_error(await client.get(TASKS_URL, params=params), 400)


async def test_large_page_keeps_counts_and_does_not_overflow_sql_offset(client):
    await add_task(client, "Единственная задача")
    page = 10 ** 25
    data = page_data(await client.get(TASKS_URL, params={"page": page, "limit": 50}))
    assert data == {"items": [], "page": page, "limit": 50, "total": 1, "total_pages": 1}
