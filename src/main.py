from dotenv import load_dotenv
import asyncio
import hashlib
import logging
import os
import secrets
from collections import defaultdict
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from json import JSONDecodeError
from typing import Annotated, Any, Literal, cast
from uuid import UUID, uuid4

from anyio import CancelScope
from fastapi import (
    APIRouter,
    Depends,
    FastAPI,
    HTTPException,
    Query,
    Response,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, EmailStr, TypeAdapter, ValidationError
from sqlalchemy import Index, delete, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DBAPIError, IntegrityError, TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import selectinload
from sqlalchemy.schema import CreateIndex
from sqlmodel import Field, Relationship, SQLModel, col, select, Column, DateTime
from sqlmodel.ext.asyncio.session import AsyncSession
from starlette.websockets import WebSocketDisconnected


logger = logging.getLogger("uvicorn.error")
WS_SEND_TIMEOUT = 5
USER_SESSION_TTL = timedelta(days=7)
USER_SESSION_TOKEN_BYTES = 32
USER_SESSION_TOKEN_LENGTH = (USER_SESSION_TOKEN_BYTES * 8 + 5) // 6
user_bearer = HTTPBearer(auto_error=False)


load_dotenv()


def get_utc_now() -> datetime:
    return datetime.now(UTC)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    async with async_session_maker() as session:
        await backfill_bot_chats(session)
    yield


POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")
POSTGRES_DB = os.getenv("POSTGRES_DB")
POSTGRES_HOST = os.getenv("POSTGRES_HOST")
POSTGRES_PORT = os.getenv("POSTGRES_PORT")
DATABASE_URL = f"postgresql+asyncpg://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

app = FastAPI(title="sudosym", lifespan=lifespan)


engine = create_async_engine(DATABASE_URL, echo=True, hide_parameters=True, future=True)
async_session_maker = async_sessionmaker(
    bind=engine, class_=AsyncSession, expire_on_commit=False
)


# Функция для создания таблиц при старте приложения
async def init_db() -> None:
    async with engine.begin() as conn:
        await conn.run_sync(SQLModel.metadata.create_all)
        await conn.execute(CreateIndex(bot_owner_index, if_not_exists=True))


# Зависимость (Dependency) для FastAPI
async def get_session() -> AsyncGenerator[AsyncSession]:
    async with async_session_maker() as session:
        yield session


class UserChatLink(SQLModel, table=True):
    __tablename__ = "user_chat_links"

    user_id: UUID = Field(foreign_key="users.id", primary_key=True)
    chat_id: UUID = Field(foreign_key="chats.id", primary_key=True)


class BotChatLink(SQLModel, table=True):
    __tablename__ = "bot_chat_links"

    bot_id: UUID = Field(foreign_key="bots.id", primary_key=True)
    chat_id: UUID = Field(foreign_key="chats.id", primary_key=True)


class BotDirectChat(SQLModel, table=True):
    __tablename__ = "bot_direct_chats"

    bot_id: UUID = Field(foreign_key="bots.id", primary_key=True)
    chat_id: UUID = Field(foreign_key="chats.id", unique=True)


class User(SQLModel, table=True):
    __tablename__ = "users"

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    username: str = Field(index=True, unique=True)
    first_name: str
    second_name: str
    email: EmailStr = Field(index=True, unique=True)
    hashed_password: str

    chats: list[Chat] = Relationship(back_populates="users", link_model=UserChatLink)


class UserSession(SQLModel, table=True):
    __tablename__ = "user_sessions"

    token_hash: str = Field(primary_key=True, max_length=64)
    user_id: UUID = Field(foreign_key="users.id", ondelete="CASCADE", index=True)
    expires_at: datetime = Field(
        sa_column=Column(DateTime(timezone=True), nullable=False)
    )


class Chat(SQLModel, table=True):
    __tablename__ = "chats"

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    name: str

    users: list[User] = Relationship(back_populates="chats", link_model=UserChatLink)
    bots: list[Bot] = Relationship(back_populates="chats", link_model=BotChatLink)
    messages: list[Message] = Relationship(back_populates="chat")


class Message(SQLModel, table=True):
    __tablename__ = "messages"

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    # Убрали foreign_key="users.id", чтобы сюда мог записываться как user.id, так и bot.id
    owner_id: UUID = Field(index=True)
    is_bot: bool = Field(default=False)
    chat_id: UUID = Field(foreign_key="chats.id")
    content: str
    time_sended: datetime = Field(default_factory=get_utc_now)
    modified_time: datetime | None = Field(default=None)

    chat: Chat | None = Relationship(back_populates="messages")


class Bot(SQLModel, table=True):
    __tablename__ = "bots"

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    owner_id: UUID = Field(foreign_key="users.id")
    username: str = Field(index=True, unique=True)
    token: str = Field(
        default_factory=lambda: secrets.token_urlsafe(32), unique=True, index=True
    )

    chats: list[Chat] = Relationship(back_populates="bots", link_model=BotChatLink)


bot_owner_index = Index(
    "ix_bots_owner_id_username", col(Bot.owner_id), col(Bot.username)
)


# --- User Schemas ---
class CreateUser(SQLModel):
    username: str
    first_name: str
    second_name: str
    email: EmailStr
    password: str


class UpdateUser(SQLModel):
    username: str | None = None
    first_name: str | None = None
    second_name: str | None = None
    email: EmailStr | None = None
    hashed_password: str | None = None


class DeleteUser(SQLModel):
    id: UUID


# --- Chat Schemas ---
class CreateChat(SQLModel):
    name: str


class UpdateChat(SQLModel):
    name: str


class DeleteChat(SQLModel):
    id: UUID


class DeleteUserFromChat(SQLModel):
    chat_id: UUID
    user_id: UUID


class DeleteMessageFromChat(SQLModel):
    chat_id: UUID
    message_id: UUID


# --- Message Schemas ---
class CreateMessage(SQLModel):
    owner_id: UUID
    chat_id: UUID
    content: str
    is_bot: bool = False
    time_sended: datetime = Field(default_factory=get_utc_now)


class UpdateMessage(SQLModel):
    message_id: UUID
    chat_id: UUID
    content: str


class MessageRead(SQLModel):
    id: UUID
    owner_id: UUID
    is_bot: bool
    chat_id: UUID
    content: str
    time_sended: datetime = Field(
        default_factory=get_utc_now,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )
    modified_time: datetime | None = Field(
        default=None,
        sa_column=Column(DateTime(timezone=True)),
    )


class WSCreateMessage(BaseModel):
    action: Literal["create"]
    content: str = Field(min_length=1)


class WSUpdateMessage(BaseModel):
    action: Literal["update"]
    message_id: UUID
    content: str = Field(min_length=1)


class WSDeleteMessage(BaseModel):
    action: Literal["delete"]
    message_id: UUID


# Объединенный тип для автоматической валидации входящего JSON
WSEventIn = Annotated[
    WSCreateMessage | WSUpdateMessage | WSDeleteMessage,
    Field(discriminator="action"),
]


class BotWSCreateMessage(BaseModel):
    action: Literal["create"]
    chat_id: UUID
    content: str = Field(min_length=1)


class BotWSUpdateMessage(BaseModel):
    action: Literal["update"]
    chat_id: UUID
    message_id: UUID
    content: str = Field(min_length=1)


class BotWSDeleteMessage(BaseModel):
    action: Literal["delete"]
    chat_id: UUID
    message_id: UUID


BotWSEventIn = Annotated[
    BotWSCreateMessage | BotWSUpdateMessage | BotWSDeleteMessage,
    Field(discriminator="action"),
]


class UserRead(SQLModel):
    id: UUID
    username: str
    first_name: str
    second_name: str
    email: EmailStr


class ChatRead(SQLModel):
    id: UUID
    name: str


class UserChatRead(ChatRead):
    bot_id: UUID | None = None


class CreateOwnBot(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    username: Annotated[str, Field(min_length=1, max_length=64)]


class CreateBot(CreateOwnBot):
    owner_id: UUID


class BotRead(SQLModel):
    id: UUID
    owner_id: UUID
    username: str


class BotWithToken(BotRead):
    token: str


async def create_user(
    session: AsyncSession, data: CreateUser, hashed_password: str
) -> User:
    # Исключаем сырой password и передаем уже захешированный
    user_data = data.model_dump(exclude={"password"})
    user = User(**user_data, hashed_password=hashed_password)

    session.add(user)
    await session.commit()
    await session.refresh(user)
    return user


async def get_user(session: AsyncSession, user_id: UUID) -> User | None:
    statement = (
        select(User)
        .where(User.id == user_id)
        .options(selectinload(cast(Any, User.chats)))
    )
    result = await session.exec(statement)
    return result.first()


async def get_users(
    session: AsyncSession, offset: int = 0, limit: int = 100
) -> list[User]:
    statement = select(User).offset(offset).limit(limit)
    result = await session.exec(statement)
    return list(result.all())


async def update_user(
    session: AsyncSession, user_id: UUID, data: UpdateUser
) -> User | None:
    user = await session.get(User, user_id)
    if not user:
        return None

    update_data = data.model_dump(exclude_unset=True)
    user.sqlmodel_update(update_data)

    session.add(user)
    if "hashed_password" in update_data:
        await session.flush()
        await session.exec(
            delete(UserSession).where(col(UserSession.user_id) == user_id)
        )
    await session.commit()
    await session.refresh(user)
    return user


async def delete_user(session: AsyncSession, data: DeleteUser) -> bool:
    user = await session.get(User, data.id)
    if not user:
        return False

    await session.delete(user)
    await session.commit()
    return True


async def create_chat(session: AsyncSession, data: CreateChat) -> Chat:
    chat = Chat.model_validate(data)
    session.add(chat)
    await session.commit()
    await session.refresh(chat)
    return chat


async def get_chat(session: AsyncSession, chat_id: UUID) -> Chat | None:
    statement = (
        select(Chat)
        .where(Chat.id == chat_id)
        .options(
            selectinload(Chat.users),  # ty: ignore[invalid-argument-type]
            selectinload(Chat.bots),  # ty: ignore[invalid-argument-type]
            selectinload(Chat.messages),  # ty: ignore[invalid-argument-type]
        )
    )
    result = await session.exec(statement)
    return result.first()


async def get_chats(
    session: AsyncSession, offset: int = 0, limit: int = 100
) -> list[Chat]:
    statement = (
        select(Chat)
        .where(col(Chat.id).not_in(select(BotDirectChat.chat_id)))
        .offset(offset)
        .limit(limit)
    )
    result = await session.exec(statement)
    return list(result.all())


async def update_chat(
    session: AsyncSession, chat_id: UUID, data: UpdateChat
) -> Chat | None:
    chat = await session.get(Chat, chat_id)
    if not chat:
        return None

    update_data = data.model_dump(exclude_unset=True)
    chat.sqlmodel_update(update_data)

    session.add(chat)
    await session.commit()
    await session.refresh(chat)
    return chat


async def delete_chat(session: AsyncSession, data: DeleteChat) -> bool:
    chat = await session.get(Chat, data.id)
    if not chat:
        return False

    await session.delete(chat)
    await session.commit()
    return True


# --- Управление связями в чате ---


async def add_user_to_chat(
    session: AsyncSession, chat_id: UUID, user_id: UUID
) -> UserChatLink:
    link = UserChatLink(chat_id=chat_id, user_id=user_id)
    session.add(link)
    await session.commit()
    return link


async def delete_user_from_chat(
    session: AsyncSession, data: DeleteUserFromChat
) -> bool:
    statement = select(UserChatLink).where(
        UserChatLink.chat_id == data.chat_id,
        UserChatLink.user_id == data.user_id,
    )
    result = await session.exec(statement)
    link = result.first()

    if not link:
        return False

    await session.delete(link)
    await session.commit()
    return True


# Оставьте в crud.py ТОЛЬКО эти варианты (старые удалите):
async def create_message(session: AsyncSession, data: CreateMessage) -> Message:
    message = Message.model_validate(data)
    session.add(message)
    await session.commit()
    await session.refresh(message)
    return message


async def update_message(
    session: AsyncSession, data: UpdateMessage, user_id: UUID
) -> Message | None:
    statement = select(Message).where(
        Message.id == data.message_id,
        Message.chat_id == data.chat_id,
        Message.owner_id == user_id,
    )
    result = await session.exec(statement)
    message = result.first()

    if not message:
        return None

    message.content = data.content
    message.modified_time = get_utc_now()

    session.add(message)
    await session.commit()
    await session.refresh(message)
    return message


async def get_chat_messages(
    session: AsyncSession,
    chat_id: UUID,
    offset: int = 0,
    limit: int = 50,
    *,
    latest: bool = False,
    after_time: datetime | None = None,
    after_id: UUID | None = None,
) -> list[Message]:
    sent_at = col(Message.time_sended)
    message_id = col(Message.id)
    statement = select(Message).where(Message.chat_id == chat_id)
    if after_time is not None and after_id is not None:
        statement = statement.where(
            tuple_(sent_at, message_id) > tuple_(after_time, after_id)
        )
    ordering = (sent_at.desc(), message_id.desc()) if latest else (sent_at, message_id)
    result = await session.exec(
        statement.order_by(*ordering).offset(offset).limit(limit)
    )
    messages = list(result.all())
    return messages[::-1] if latest else messages


async def delete_message_from_chat(
    session: AsyncSession, data: DeleteMessageFromChat, user_id: UUID
) -> bool:
    statement = select(Message).where(
        Message.id == data.message_id,
        Message.chat_id == data.chat_id,
        Message.owner_id == user_id,
    )
    result = await session.exec(statement)
    message = result.first()

    if not message:
        return False

    await session.delete(message)
    await session.commit()
    return True


async def create_bot_chat(session: AsyncSession, bot: Bot) -> None:
    chat = Chat(name=bot.username)
    session.add(chat)
    await session.flush()
    session.add_all(
        [
            UserChatLink(user_id=bot.owner_id, chat_id=chat.id),
            BotChatLink(bot_id=bot.id, chat_id=chat.id),
            BotDirectChat(bot_id=bot.id, chat_id=chat.id),
        ]
    )


async def backfill_bot_chats(session: AsyncSession) -> None:
    statement = (
        select(Bot)
        .where(col(Bot.id).not_in(select(BotDirectChat.bot_id)))
        .order_by(col(Bot.id))
        .with_for_update()
    )
    for bot in (await session.exec(statement)).all():
        # Another worker may have created the chat while this one waited for the lock.
        if await session.get(BotDirectChat, bot.id) is None:
            await create_bot_chat(session, bot)
    await session.commit()


async def bot_chat_owner(session: AsyncSession, chat_id: UUID) -> UUID | None:
    statement = (
        select(Bot.owner_id)
        .join(BotDirectChat, col(BotDirectChat.bot_id) == col(Bot.id))
        .where(BotDirectChat.chat_id == chat_id)
    )
    return (await session.exec(statement)).one_or_none()


async def require_regular_chat(session: AsyncSession, chat_id: UUID) -> None:
    if await bot_chat_owner(session, chat_id) is not None:
        raise HTTPException(status_code=404, detail="Chat not found")


async def create_bot(
    session: AsyncSession, owner_id: UUID, username: str
) -> Bot | None:
    bot = Bot(owner_id=owner_id, username=username)
    statement = (
        insert(Bot)
        .values(id=bot.id, owner_id=owner_id, username=username, token=bot.token)
        .on_conflict_do_nothing(index_elements=[col(Bot.username)])
        .returning(Bot)
    )
    created = (await session.exec(statement)).scalar_one_or_none()
    if created is not None:
        await create_bot_chat(session, created)
    await session.commit()
    return created


async def get_user_bots(session: AsyncSession, owner_id: UUID) -> list[BotWithToken]:
    statement = (
        select(Bot.id, Bot.owner_id, Bot.username, Bot.token)
        .where(Bot.owner_id == owner_id)
        .order_by(col(Bot.username))
    )
    bots = await session.exec(statement)
    return [
        BotWithToken(id=bot_id, owner_id=bot_owner_id, username=username, token=token)
        for bot_id, bot_owner_id, username, token in bots
    ]


async def get_bot(session: AsyncSession, bot_id: UUID) -> Bot | None:
    statement = (
        select(Bot).where(Bot.id == bot_id).options(selectinload(cast(Any, Bot.chats)))
    )
    result = await session.exec(statement)
    return result.first()


async def get_bot_by_token(session: AsyncSession, token: str) -> Bot | None:
    statement = select(Bot).where(Bot.token == token)
    result = await session.exec(statement)
    return result.first()


async def add_bot_to_chat(
    session: AsyncSession, chat_id: UUID, bot_id: UUID
) -> BotChatLink:
    link = BotChatLink(chat_id=chat_id, bot_id=bot_id)
    session.add(link)
    await session.commit()
    return link


async def remove_bot_from_chat(
    session: AsyncSession, chat_id: UUID, bot_id: UUID
) -> bool:
    statement = select(BotChatLink).where(
        BotChatLink.chat_id == chat_id,
        BotChatLink.bot_id == bot_id,
    )
    result = await session.exec(statement)
    link = result.first()
    if not link:
        return False
    await session.delete(link)
    await session.commit()
    return True


class ConnectionManager:
    def __init__(self) -> None:
        # Комнаты чатов: {chat_id: {ws_1, ws_2, ...}}
        self.active_connections: dict[UUID, set[WebSocket]] = defaultdict(set)
        # Активные сокеты ботов: {bot_id: ws}
        self.bot_connections: dict[UUID, WebSocket] = {}
        self.connection_scopes: dict[WebSocket, CancelScope] = {}

    async def connect(self, chat_id: UUID, websocket: WebSocket) -> None:
        await websocket.accept()
        self.active_connections[chat_id].add(websocket)

    async def connect_bot(
        self, bot_id: UUID, chat_ids: list[UUID], websocket: WebSocket
    ) -> None:
        await websocket.accept()
        self.bot_connections[bot_id] = websocket
        for chat_id in chat_ids:
            self.active_connections[chat_id].add(websocket)

    def subscribe_bot_to_chat(self, bot_id: UUID, chat_id: UUID) -> None:
        ws = self.bot_connections.get(bot_id)
        if ws:
            self.active_connections[chat_id].add(ws)

    def unsubscribe_bot_from_chat(self, bot_id: UUID, chat_id: UUID) -> None:
        ws = self.bot_connections.get(bot_id)
        if ws is not None:
            self.disconnect(chat_id, ws)

    def disconnect(self, chat_id: UUID, websocket: WebSocket) -> None:
        connections = self.active_connections.get(chat_id)
        if connections is None:
            return
        connections.discard(websocket)
        if not connections:
            del self.active_connections[chat_id]

    def disconnect_bot(self, bot_id: UUID, websocket: WebSocket) -> None:
        if self.bot_connections.get(bot_id) is websocket:
            del self.bot_connections[bot_id]
        for chat_id in list(self.active_connections):
            self.disconnect(chat_id, websocket)

    async def broadcast(self, chat_id: UUID, message_data: dict) -> None:
        connections = self.active_connections.get(chat_id)
        if not connections:
            return
        stalled = await asyncio.gather(
            *(
                self._deliver(chat_id, connection, message_data)
                for connection in connections
            )
        )
        # Завершаем обработчики после того, как рассылка остальным уже закончилась.
        for scope in stalled:
            if scope is not None:
                scope.cancel()

    async def _deliver(
        self, chat_id: UUID, connection: WebSocket, message_data: dict
    ) -> CancelScope | None:
        try:
            async with asyncio.timeout(WS_SEND_TIMEOUT):
                await connection.send_json(message_data)
            return None
        except WebSocketDisconnect, WebSocketDisconnected:
            self.disconnect(chat_id, connection)
            return None
        except TimeoutError:
            logger.warning("WebSocket delivery timed out in chat %s", chat_id)
        except RuntimeError:
            logger.exception("WebSocket delivery failed in chat %s", chat_id)

        self.disconnect(chat_id, connection)
        scope = self.connection_scopes.pop(connection, None)
        if scope is None:
            return None
        try:
            async with asyncio.timeout(WS_SEND_TIMEOUT):
                await connection.close(
                    code=status.WS_1013_TRY_AGAIN_LATER,
                    reason="Message delivery failed",
                )
        except TimeoutError, RuntimeError, OSError, WebSocketDisconnect:
            # Если кадр Close не ушёл, выход из ASGI-обработчика закроет транспорт.
            return scope
        return None


manager = ConnectionManager()

ws_event_adapter = TypeAdapter(WSEventIn)
bot_ws_event_adapter = TypeAdapter(BotWSEventIn)


async def is_user_in_chat(chat_id: UUID, user_id: UUID) -> bool:
    async with async_session_maker() as session:
        statement = select(UserChatLink).where(
            UserChatLink.chat_id == chat_id,
            UserChatLink.user_id == user_id,
        )
        result = await session.exec(statement)
        return result.first() is not None


@app.websocket("/ws/chats/{chat_id}")
async def chat_websocket(
    websocket: WebSocket,
    chat_id: UUID,
    user_id: UUID = Query(...),
):
    async with async_session_maker() as session:
        owner_id = await bot_chat_owner(session, chat_id)
        if owner_id is not None:
            scheme, _, token = websocket.headers.get("authorization", "").partition(" ")
            authenticated_id = (
                await find_session_user_id(session, token)
                if scheme.lower() == "bearer"
                else None
            )
            if authenticated_id != owner_id or user_id != owner_id:
                await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
                return

    if not await is_user_in_chat(chat_id, user_id):
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return

    await serve_chat_socket(websocket, user_id, chat_id)


async def apply_ws_message(
    event: WSEventIn | BotWSEventIn, chat_id: UUID, owner_id: UUID, is_bot: bool
) -> dict[str, Any]:
    async with async_session_maker() as session:
        if event.action == "create":
            message = await create_message(
                session,
                CreateMessage(
                    owner_id=owner_id,
                    chat_id=chat_id,
                    content=event.content,
                    is_bot=is_bot,
                ),
            )
            return {"action": "created", "data": message.model_dump(mode="json")}

        if event.action == "update":
            message = await update_message(
                session,
                UpdateMessage(
                    message_id=event.message_id, chat_id=chat_id, content=event.content
                ),
                owner_id,
            )
            if message is not None:
                return {"action": "updated", "data": message.model_dump(mode="json")}
        else:
            deleted = await delete_message_from_chat(
                session,
                DeleteMessageFromChat(chat_id=chat_id, message_id=event.message_id),
                owner_id,
            )
            if deleted:
                return {
                    "action": "deleted",
                    "data": {
                        "chat_id": str(chat_id),
                        "message_id": str(event.message_id),
                    },
                }

    return {"action": "error", "message": "Message not found or access denied"}


async def serve_chat_socket(
    websocket: WebSocket,
    owner_id: UUID,
    chat_id: UUID | None = None,
    *,
    is_bot: bool = False,
    bot_chat_ids: list[UUID] | None = None,
) -> None:
    with CancelScope() as scope:
        manager.connection_scopes[websocket] = scope
        try:
            if chat_id is None:
                await manager.connect_bot(owner_id, bot_chat_ids or [], websocket)
            else:
                await manager.connect(chat_id, websocket)

            while True:
                try:
                    raw_data = await websocket.receive_json()
                except JSONDecodeError, KeyError:
                    await websocket.send_json(
                        {"action": "error", "message": "Expected a JSON text message"}
                    )
                    continue

                try:
                    event: WSEventIn | BotWSEventIn
                    if chat_id is None:
                        event = bot_ws_event_adapter.validate_python(raw_data)
                        target_chat_id = event.chat_id
                    else:
                        event = ws_event_adapter.validate_python(raw_data)
                        target_chat_id = chat_id
                except ValidationError as error:
                    await websocket.send_json(
                        {"action": "error", "details": error.errors()}
                    )
                    continue

                try:
                    if chat_id is None and not await is_bot_in_chat(
                        target_chat_id, owner_id
                    ):
                        message = {
                            "action": "error",
                            "message": "Bot is not a member of this chat",
                        }
                    else:
                        message = await apply_ws_message(
                            event, target_chat_id, owner_id, is_bot
                        )
                except DBAPIError, PoolTimeoutError, OSError:
                    logger.exception(
                        "WebSocket message operation failed in chat %s", target_chat_id
                    )
                    message = {
                        "action": "error",
                        "message": "Could not confirm message operation",
                    }

                if message["action"] == "error":
                    await websocket.send_json(message)
                else:
                    await manager.broadcast(target_chat_id, message)
        except WebSocketDisconnect, WebSocketDisconnected:
            pass
        finally:
            manager.connection_scopes.pop(websocket, None)
            if chat_id is None:
                manager.disconnect_bot(owner_id, websocket)
            else:
                manager.disconnect(chat_id, websocket)


@app.get("/health")
def health() -> dict[str, int]:
    return {"status": 200}


router = APIRouter(prefix="/users", tags=["Users"])


def hash_password(password: str) -> str:
    # В продакшене замените на bcrypt/argon2 (например, через pwdlib)
    return hashlib.sha256(password.encode()).hexdigest()


class LoginData(SQLModel):
    username: str
    password: str


class LoginRead(UserRead):
    access_token: str
    token_type: Literal["bearer"] = "bearer"
    expires_at: datetime


def user_token_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


async def find_session_user_id(session: AsyncSession, token: str) -> UUID | None:
    if len(token) != USER_SESSION_TOKEN_LENGTH:
        return None
    statement = select(UserSession.user_id).where(
        UserSession.token_hash == user_token_hash(token),
        col(UserSession.expires_at) > get_utc_now(),
    )
    return (await session.exec(statement)).one_or_none()


async def optional_current_user_id(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(user_bearer)],
    session: AsyncSession = Depends(get_session),
) -> UUID | None:
    if credentials is None:
        return None
    return await find_session_user_id(session, credentials.credentials)


OptionalUserId = Annotated[UUID | None, Depends(optional_current_user_id)]


def require_current_user_id(
    user_id: OptionalUserId,
) -> UUID:
    if user_id is not None:
        return user_id

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Valid user session required",
        headers={"WWW-Authenticate": "Bearer"},
    )


CurrentUserId = Annotated[UUID, Depends(require_current_user_id)]


@router.post("/login", response_model=LoginRead)
async def api_login(
    data: LoginData, response: Response, session: AsyncSession = Depends(get_session)
):
    result = await session.exec(
        select(User).where(User.username == data.username).with_for_update()
    )
    user = result.first()
    if not user or not secrets.compare_digest(
        user.hashed_password, hash_password(data.password)
    ):
        raise HTTPException(status_code=401, detail="Invalid credentials")

    token = secrets.token_urlsafe(USER_SESSION_TOKEN_BYTES)
    now = get_utc_now()
    expires_at = now + USER_SESSION_TTL
    await session.exec(
        delete(UserSession).where(
            col(UserSession.user_id) == user.id, col(UserSession.expires_at) <= now
        )
    )
    session.add(
        UserSession(
            token_hash=user_token_hash(token), user_id=user.id, expires_at=expires_at
        )
    )
    await session.commit()
    response.headers["Cache-Control"] = "no-store"
    return LoginRead(
        **UserRead.model_validate(user).model_dump(),
        access_token=token,
        expires_at=expires_at,
    )


@router.post(
    "/me/bots", response_model=BotWithToken, status_code=status.HTTP_201_CREATED
)
async def api_create_own_bot(
    data: CreateOwnBot,
    response: Response,
    current_user_id: CurrentUserId,
    session: AsyncSession = Depends(get_session),
):
    bot = await create_bot(session, current_user_id, data.username)
    if bot is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail="Bot username already exists"
        )
    response.headers["Cache-Control"] = "no-store"
    return bot


@router.get("/me/bots", response_model=list[BotWithToken])
async def api_list_own_bots(
    response: Response,
    current_user_id: CurrentUserId,
    session: AsyncSession = Depends(get_session),
):
    response.headers["Cache-Control"] = "no-store"
    return await get_user_bots(session, current_user_id)


@router.get("/by-username/{username}", response_model=UserRead)
async def api_get_user_by_username(
    username: str, session: AsyncSession = Depends(get_session)
):
    result = await session.exec(select(User).where(User.username == username))
    user = result.first()
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    return user


@router.get(
    "/{user_id}/chats",
    response_model=list[UserChatRead],
    response_model_exclude_none=True,
)
async def api_user_chats(
    user_id: UUID,
    current_user_id: OptionalUserId,
    session: AsyncSession = Depends(get_session),
):
    user = await session.get(User, user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    statement = (
        select(Chat.id, Chat.name, BotDirectChat.bot_id)
        .join(UserChatLink, col(UserChatLink.chat_id) == col(Chat.id))
        .outerjoin(BotDirectChat, col(BotDirectChat.chat_id) == col(Chat.id))
        .where(UserChatLink.user_id == user_id)
        .order_by(col(Chat.name), col(Chat.id))
    )
    if current_user_id != user_id:
        statement = statement.where(col(BotDirectChat.bot_id).is_(None))
    return [
        UserChatRead(id=chat_id, name=name, bot_id=bot_id)
        for chat_id, name, bot_id in await session.exec(statement)
    ]


@router.post("/", response_model=UserRead, status_code=status.HTTP_201_CREATED)
async def api_create_user(
    data: CreateUser, session: AsyncSession = Depends(get_session)
):
    try:
        return await create_user(session, data, hash_password(data.password))
    except IntegrityError:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="User with this username or email already exists",
        )


@router.get("/", response_model=list[UserRead])
async def api_get_users(
    offset: int = 0,
    limit: int = 100,
    session: AsyncSession = Depends(get_session),
):
    return await get_users(session, offset=offset, limit=limit)


@router.get("/{user_id}", response_model=UserRead)
async def api_get_user(user_id: UUID, session: AsyncSession = Depends(get_session)):
    user = await get_user(session, user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    return user


@router.patch("/{user_id}", response_model=UserRead)
async def api_update_user(
    user_id: UUID,
    data: UpdateUser,
    current_user_id: CurrentUserId,
    session: AsyncSession = Depends(get_session),
):
    if user_id != current_user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="Cannot update another user"
        )
    try:
        user = await update_user(session, user_id, data)
    except IntegrityError:
        await session.rollback()
        raise HTTPException(status_code=400, detail="Username or email already taken")
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    return user


@router.delete("/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
async def api_delete_user(
    user_id: UUID,
    current_user_id: CurrentUserId,
    session: AsyncSession = Depends(get_session),
):
    if user_id != current_user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="Cannot delete another user"
        )
    is_deleted = await delete_user(session, DeleteUser(id=user_id))
    if not is_deleted:
        raise HTTPException(status_code=404, detail="User not found")


chat_router = APIRouter(prefix="/chats", tags=["Chats"])


@chat_router.post("/", response_model=ChatRead, status_code=status.HTTP_201_CREATED)
async def api_create_chat(
    data: CreateChat, session: AsyncSession = Depends(get_session)
):
    return await create_chat(session, data)


@chat_router.get("/", response_model=list[ChatRead])
async def api_get_chats(
    offset: int = 0,
    limit: int = 100,
    session: AsyncSession = Depends(get_session),
):
    return await get_chats(session, offset=offset, limit=limit)


@chat_router.get("/{chat_id}", response_model=ChatRead)
async def api_get_chat(chat_id: UUID, session: AsyncSession = Depends(get_session)):
    await require_regular_chat(session, chat_id)
    chat = await get_chat(session, chat_id)
    if not chat:
        raise HTTPException(status_code=404, detail="Chat not found")
    return chat


@chat_router.patch("/{chat_id}", response_model=ChatRead)
async def api_update_chat(
    chat_id: UUID,
    data: UpdateChat,
    session: AsyncSession = Depends(get_session),
):
    await require_regular_chat(session, chat_id)
    chat = await update_chat(session, chat_id, data)
    if not chat:
        raise HTTPException(status_code=404, detail="Chat not found")
    return chat


@chat_router.delete("/{chat_id}", status_code=status.HTTP_204_NO_CONTENT)
async def api_delete_chat(chat_id: UUID, session: AsyncSession = Depends(get_session)):
    await require_regular_chat(session, chat_id)
    is_deleted = await delete_chat(session, DeleteChat(id=chat_id))
    if not is_deleted:
        raise HTTPException(status_code=404, detail="Chat not found")


# --- Управление участниками чата ---


@chat_router.post("/{chat_id}/users/{user_id}", status_code=status.HTTP_201_CREATED)
async def api_add_user_to_chat(
    chat_id: UUID,
    user_id: UUID,
    session: AsyncSession = Depends(get_session),
):
    await require_regular_chat(session, chat_id)
    try:
        await add_user_to_chat(session, chat_id, user_id)
        return {"status": "added", "chat_id": chat_id, "user_id": user_id}
    except IntegrityError:
        await session.rollback()
        raise HTTPException(
            status_code=400,
            detail="Chat or User does not exist, or User is already in Chat",
        )


@chat_router.delete(
    "/{chat_id}/users/{user_id}", status_code=status.HTTP_204_NO_CONTENT
)
async def api_remove_user_from_chat(
    chat_id: UUID,
    user_id: UUID,
    session: AsyncSession = Depends(get_session),
):
    await require_regular_chat(session, chat_id)
    is_removed = await delete_user_from_chat(
        session, DeleteUserFromChat(chat_id=chat_id, user_id=user_id)
    )
    if not is_removed:
        raise HTTPException(status_code=404, detail="User is not in this chat")


message_router = APIRouter(prefix="/messages", tags=["Messages"])


@message_router.post(
    "/", response_model=MessageRead, status_code=status.HTTP_201_CREATED
)
async def api_create_message(
    data: CreateMessage, session: AsyncSession = Depends(get_session)
):
    await require_regular_chat(session, data.chat_id)
    try:
        return await create_message(session, data)
    except IntegrityError:
        await session.rollback()
        raise HTTPException(status_code=400, detail="Invalid owner_id or chat_id")


@message_router.get("/chat/{chat_id}", response_model=list[MessageRead])
async def api_get_chat_messages(
    chat_id: UUID,
    current_user_id: OptionalUserId,
    offset: int = 0,
    limit: int = 50,
    latest: bool = False,
    after_time: datetime | None = None,
    after_id: UUID | None = None,
    session: AsyncSession = Depends(get_session),
):
    owner_id = await bot_chat_owner(session, chat_id)
    if owner_id is not None and current_user_id != owner_id:
        raise HTTPException(status_code=404, detail="Chat not found")
    if (after_time is None) != (after_id is None):
        raise HTTPException(
            status_code=422, detail="after_time and after_id must be used together"
        )
    return await get_chat_messages(
        session,
        chat_id=chat_id,
        offset=offset,
        limit=limit,
        latest=latest,
        after_time=after_time,
        after_id=after_id,
    )


@message_router.patch("/", response_model=MessageRead)
async def api_update_message(
    data: UpdateMessage,
    user_id: UUID = Query(..., description="ID автора сообщения"),
    session: AsyncSession = Depends(get_session),
):
    await require_regular_chat(session, data.chat_id)
    msg = await update_message(session, data, user_id=user_id)
    if not msg:
        raise HTTPException(
            status_code=404, detail="Message not found or access denied"
        )
    return msg


@message_router.delete("/", status_code=status.HTTP_204_NO_CONTENT)
async def api_delete_message(
    data: DeleteMessageFromChat,
    user_id: UUID = Query(..., description="ID автора сообщения"),
    session: AsyncSession = Depends(get_session),
):
    await require_regular_chat(session, data.chat_id)
    is_deleted = await delete_message_from_chat(session, data, user_id=user_id)
    if not is_deleted:
        raise HTTPException(
            status_code=404, detail="Message not found or access denied"
        )


bot_router = APIRouter(prefix="/bots", tags=["Bots"])


@bot_router.post(
    "/",
    response_model=BotWithToken,
    status_code=status.HTTP_201_CREATED,
    deprecated=True,
)
async def api_create_bot(
    data: CreateBot,
    response: Response,
    current_user_id: CurrentUserId,
    session: AsyncSession = Depends(get_session),
):
    if data.owner_id != current_user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Cannot create a bot for another user",
        )
    bot = await create_bot(session, current_user_id, data.username)
    if bot is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail="Bot username already exists"
        )
    response.headers["Cache-Control"] = "no-store"
    return bot


@bot_router.get("/{bot_id}", response_model=BotRead)
async def api_get_bot(bot_id: UUID, session: AsyncSession = Depends(get_session)):
    bot = await get_bot(session, bot_id)
    if not bot:
        raise HTTPException(status_code=404, detail="Bot not found")
    return bot


@router.post("/{bot_id}/chats/{chat_id}", status_code=status.HTTP_201_CREATED)
async def api_add_bot_to_chat(
    bot_id: UUID,
    chat_id: UUID,
    session: AsyncSession = Depends(get_session),
):
    await require_regular_chat(session, chat_id)
    try:
        await add_bot_to_chat(session, chat_id=chat_id, bot_id=bot_id)
        # Если бот сейчас онлайн по WS — сразу подписываем его на новый чат
        manager.subscribe_bot_to_chat(bot_id, chat_id)
        return {"status": "added", "bot_id": bot_id, "chat_id": chat_id}
    except IntegrityError:
        await session.rollback()
        raise HTTPException(
            status_code=400,
            detail="Bot or Chat not found, or Bot is already in this chat",
        )


@router.delete("/{bot_id}/chats/{chat_id}", status_code=status.HTTP_204_NO_CONTENT)
async def api_remove_bot_from_chat(
    bot_id: UUID,
    chat_id: UUID,
    session: AsyncSession = Depends(get_session),
):
    await require_regular_chat(session, chat_id)
    removed = await remove_bot_from_chat(session, chat_id=chat_id, bot_id=bot_id)
    if not removed:
        raise HTTPException(status_code=404, detail="Bot is not in this chat")
    # Отписываем активный сокет бота от этого чата
    manager.unsubscribe_bot_from_chat(bot_id, chat_id)


async def is_bot_in_chat(chat_id: UUID, bot_id: UUID) -> bool:
    async with async_session_maker() as session:
        statement = select(BotChatLink).where(
            BotChatLink.chat_id == chat_id,
            BotChatLink.bot_id == bot_id,
        )
        result = await session.exec(statement)
        return result.first() is not None


@router.websocket("/ws/bots/chats/{chat_id}")
async def bot_chat_websocket(
    websocket: WebSocket,
    chat_id: UUID,
    token: str = Query(..., description="Секретный токен бота"),
):
    # 1. Аутентифицируем бота по токену
    async with async_session_maker() as session:
        bot = await get_bot_by_token(session, token)

    if not bot or not await is_bot_in_chat(chat_id, bot.id):
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return

    await serve_chat_socket(websocket, bot.id, chat_id, is_bot=True)


async def get_bot_with_chats_by_token(session: AsyncSession, token: str) -> Bot | None:
    statement = (
        select(Bot)
        .where(Bot.token == token)
        .options(selectinload(cast(Any, Bot.chats)))
    )
    result = await session.exec(statement)
    return result.first()


@app.websocket("/ws/bots")
async def bot_global_websocket(
    websocket: WebSocket,
    token: str = Query(..., description="Секретный токен бота"),
):
    # 1. Ищем бота и все его чаты
    async with async_session_maker() as session:
        bot = await get_bot_with_chats_by_token(session, token)

    if not bot:
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return

    await serve_chat_socket(
        websocket, bot.id, is_bot=True, bot_chat_ids=[chat.id for chat in bot.chats]
    )


app.include_router(router)
app.include_router(chat_router)
app.include_router(bot_router)
app.include_router(message_router)
