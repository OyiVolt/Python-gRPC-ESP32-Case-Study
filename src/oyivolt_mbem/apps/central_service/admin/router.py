"""Admin user management endpoints for Central."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Request

from oyivolt_mbem.apps.central_service.admin import service
from oyivolt_mbem.apps.central_service.admin.schemas import (
    CreateUserRequest,
    UpdateUserRequest,
    UserSummary,
)
from oyivolt_mbem.core.common.auth import (
    AuthenticatedUser,
    get_authenticated_user,
    require_roles,
)
from oyivolt_mbem.core.common.user_store import UserStore

router = APIRouter(
    prefix="/api/admin",
    tags=["Admin"],
    dependencies=[Depends(require_roles(get_authenticated_user, "admin"))],
)


@router.get("/users", response_model=list[UserSummary])
async def list_users(request: Request) -> list[UserSummary]:
    store: UserStore = request.app.state.user_store
    return await service.list_users(store)


@router.post("/users", response_model=UserSummary, status_code=201)
async def create_user(
    request: Request,
    body: CreateUserRequest,
) -> UserSummary:
    store: UserStore = request.app.state.user_store
    return await service.create_user(store, body)


@router.patch("/users/{username}", response_model=UserSummary)
async def update_user(
    username: str,
    request: Request,
    body: UpdateUserRequest,
) -> UserSummary:
    store: UserStore = request.app.state.user_store
    return await service.update_user(store, username, body)


@router.delete("/users/{username}")
async def delete_user(
    username: str,
    request: Request,
    current_user: Annotated[AuthenticatedUser, Depends(get_authenticated_user)],
) -> dict[str, bool]:
    store: UserStore = request.app.state.user_store
    return await service.delete_user(store, username, current_user)
