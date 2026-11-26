import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Annotated

from fastapi import FastAPI, HTTPException, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import (
    AfterValidator, BaseModel, ConfigDict, StrictBool, StringConstraints,
    field_validator, model_validator,
)
from starlette.exceptions import HTTPException as StarletteHTTPException


DEFAULT_DB = Path(__file__).resolve().parents[1] / ".run" / "tasks.sqlite3"
TITLE_ERROR = "Название задачи должно содержать от 1 до 200 символов"
COMPLETED_ERROR = "Поле completed должно быть логическим значением"
NOT_FOUND = "Задача не найдена"
MAX_ID = (1 << 63) - 1
STATUS_FILTER = {"all": None, "active": 0, "completed": 1}
TASK_FILTER = """
    WHERE (? = '' OR instr(CASEFOLD(title), ?) > 0)
      AND (? IS NULL OR completed = ?)
"""


def valid_title(value: str) -> str:
    if "\x00" in value:
        raise ValueError("Название задачи не должно содержать нулевой символ")
    return value


Title = Annotated[
    str,
    StringConstraints(strict=True, strip_whitespace=True, min_length=1, max_length=200),
    AfterValidator(valid_title),
]


class TaskInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: Title
    completed: StrictBool = False


class TaskUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: Title | None = None
    completed: StrictBool | None = None

    @field_validator("title", "completed")
    @classmethod
    def reject_null(cls, value):
        if value is None:
            raise ValueError("Поле не может быть null")
        return value

    @model_validator(mode="after")
    def require_change(self):
        if not self.model_fields_set:
            raise ValueError("Укажите название или состояние задачи")
        return self


class Task(BaseModel):
    id: int
    title: str
    completed: bool
    created_at: str


class TaskPage(BaseModel):
    items: list[Task]
    page: int
    limit: int
    total: int
    total_pages: int


class TaskStats(BaseModel):
    total: int
    completed: int
    active: int
    completion_percent: int


def query_integer(value: str, name: str, maximum: int | None = None) -> int:
    error = f"Параметр {name} должен быть целым числом от 1"
    if maximum is not None:
        error += f" до {maximum}"
    try:
        number = int(value) if value.isascii() and value.isdecimal() else 0
    except ValueError:
        number = 0
    if number < 1 or (maximum is not None and number > maximum):
        raise HTTPException(status_code=400, detail=error)
    return number


class TaskStore:
    def __init__(self, db_path: Path):
        self.db_path = db_path
        db_path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    title TEXT NOT NULL CHECK (length(title) BETWEEN 1 AND 200),
                    completed INTEGER NOT NULL DEFAULT 0 CHECK (completed IN (0, 1)),
                    created_at TEXT NOT NULL DEFAULT (
                        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                    )
                )
            """)

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.db_path, timeout=5)
        db.row_factory = sqlite3.Row
        db.create_function("CASEFOLD", 1, str.casefold, deterministic=True)
        try:
            with db:
                yield db
        finally:
            db.close()

    def list_tasks(self, query: str, completed: int | None, page: int, limit: int) -> TaskPage:
        filters = (query, query, completed, completed)
        offset = (page - 1) * limit
        with self.connect() as db:
            db.execute("BEGIN")
            total = db.execute(f"SELECT COUNT(*) FROM tasks {TASK_FILTER}", filters).fetchone()[0]
            rows = []
            if offset < total:
                rows = db.execute(
                    f"""SELECT * FROM tasks {TASK_FILTER}
                        ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?""",
                    (*filters, limit, offset),
                ).fetchall()
        return TaskPage(
            items=[Task.model_validate(dict(row)) for row in rows],
            page=page, limit=limit, total=total, total_pages=(total + limit - 1) // limit,
        )

    def add_task(self, data: TaskInput) -> Task:
        with self.connect() as db:
            row = db.execute(
                "INSERT INTO tasks (title, completed) VALUES (?, ?) RETURNING *",
                (data.title, data.completed),
            ).fetchone()
        return Task.model_validate(dict(row))

    def stats(self) -> TaskStats:
        with self.connect() as db:
            row = db.execute("""
                SELECT total, completed, total - completed AS active,
                       COALESCE(CAST(ROUND(
                           100.0 * completed / NULLIF(total, 0)
                       ) AS INTEGER), 0) AS completion_percent
                FROM (
                    SELECT COUNT(*) AS total, COALESCE(SUM(completed), 0) AS completed
                    FROM tasks
                )
            """).fetchone()
        return TaskStats.model_validate(dict(row))

    def update_task(self, task_id: int, data: TaskUpdate) -> Task | None:
        if not 1 <= task_id <= MAX_ID:
            return None
        with self.connect() as db:
            row = db.execute(
                """UPDATE tasks
                   SET title = COALESCE(?, title), completed = COALESCE(?, completed)
                   WHERE id = ? RETURNING *""",
                (data.title, data.completed, task_id),
            ).fetchone()
        return Task.model_validate(dict(row)) if row is not None else None

    def delete_task(self, task_id: int) -> bool:
        if not 1 <= task_id <= MAX_ID:
            return False
        with self.connect() as db:
            result = db.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
        return result.rowcount == 1


def create_app(db_path: Path | None = None) -> FastAPI:
    app = FastAPI(openapi_url=None)
    store = TaskStore(Path(db_path or os.getenv("TASKS_DB_PATH") or DEFAULT_DB))

    @app.exception_handler(RequestValidationError)
    async def validation_error(_request, exc):
        issue = exc.errors()[0]
        location, kind = issue["loc"], issue["type"]
        if kind == "extra_forbidden":
            message = "Передано неизвестное поле"
        elif location == ("body", "title"):
            invalid_title = issue.get("input")
            message = (
                "Название задачи не должно содержать нулевой символ"
                if isinstance(invalid_title, str) and "\x00" in invalid_title
                else TITLE_ERROR
            )
        elif location == ("body", "completed"):
            message = COMPLETED_ERROR
        elif location == ("body",) and kind == "value_error":
            message = "Укажите название или состояние задачи"
        else:
            message = "Некорректные данные запроса"
        return JSONResponse(status_code=400, content={"error": message})

    @app.exception_handler(StarletteHTTPException)
    async def http_error(_request, exc):
        return JSONResponse(
            status_code=exc.status_code, content={"error": exc.detail}, headers=exc.headers
        )

    @app.get("/apihealth")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/tasks", response_model=TaskPage)
    def list_tasks(q: str = "", status: str = "all", page: str = "1", limit: str = "10") -> TaskPage:
        if status not in STATUS_FILTER:
            raise HTTPException(status_code=400, detail="Статус должен быть all, active или completed")
        return store.list_tasks(
            q.strip().casefold(), STATUS_FILTER[status],
            query_integer(page, "page"), query_integer(limit, "limit", 50),
        )

    @app.post("/api/tasks", response_model=Task, status_code=status.HTTP_201_CREATED)
    def add_task(data: TaskInput) -> Task:
        return store.add_task(data)

    @app.get("/api/tasks/stats", response_model=TaskStats)
    def task_stats() -> TaskStats:
        return store.stats()

    @app.patch("/api/tasks/{task_id}", response_model=Task)
    def update_task(task_id: int, data: TaskUpdate) -> Task:
        task = store.update_task(task_id, data)
        if task is None:
            raise HTTPException(status_code=404, detail=NOT_FOUND)
        return task

    @app.delete("/api/tasks/{task_id}", status_code=status.HTTP_204_NO_CONTENT)
    def delete_task(task_id: int) -> Response:
        if not store.delete_task(task_id):
            raise HTTPException(status_code=404, detail=NOT_FOUND)
        return Response(status_code=status.HTTP_204_NO_CONTENT)

    return app


app = create_app()
