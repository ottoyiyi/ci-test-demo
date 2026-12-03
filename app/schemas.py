from datetime import datetime
import os
from pathlib import Path
from pydantic import BaseModel, Field

from app.models import (
    ACTIVE_TASK_STATUSES,
    DOWNLOADABLE_TASK_STATUSES,
    Task,
)


class UrlItemStatus(BaseModel):
    url: str
    status: str
    error: str | None = None


class TaskCreateRequest(BaseModel):
    urls: list[str] = Field(..., min_length=1, description="要爬取的網址清單")


class TaskResponse(BaseModel):
    id: str
    status: str
    total_urls: int
    completed_urls: int
    failed_urls: int
    urls_json: list[UrlItemStatus]
    error_message: str | None = None
    can_cancel: bool
    can_download: bool
    created_at: datetime
    updated_at: datetime


class TaskListResponse(BaseModel):
    tasks: list[TaskResponse]
    has_active: bool


def is_safe_existing_output_file(file_path: str | None, output_dir: str) -> bool:
    if not file_path:
        return False
    try:
        resolved_dir = Path(output_dir).resolve()
        resolved_file = Path(file_path).resolve()
        if not resolved_file.is_relative_to(resolved_dir):
            return False
        return os.path.isfile(resolved_file)
    except OSError:
        return False


def serialize_task(task: Task, output_dir: str) -> TaskResponse:
    can_cancel = task.status in {"PENDING", "RUNNING"}
    can_download = (
        task.status in DOWNLOADABLE_TASK_STATUSES
        and is_safe_existing_output_file(task.file_path, output_dir)
    )
    url_items = [
        UrlItemStatus(
            url=str(item.get("url", "")),
            status=str(item.get("status", "PENDING")),
            error=item.get("error"),
        )
        for item in (task.urls_json or [])
    ]
    return TaskResponse(
        id=task.id,
        status=task.status,
        total_urls=task.total_urls,
        completed_urls=task.completed_urls,
        failed_urls=task.failed_urls,
        urls_json=url_items,
        error_message=task.error_message,
        can_cancel=can_cancel,
        can_download=can_download,
        created_at=task.created_at,
        updated_at=task.updated_at,
    )


def has_any_active_task(tasks: list[TaskResponse]) -> bool:
    return any(t.status in ACTIVE_TASK_STATUSES for t in tasks)
