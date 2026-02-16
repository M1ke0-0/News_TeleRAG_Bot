import aiosqlite
from typing import List, Optional, Set, TYPE_CHECKING
from source.Logging import Logger
import os

from source.Database.Models import UserModel, ChannelModel

if TYPE_CHECKING:
    from source.TelegramMessageScrapper.PyroClient import PyroClient

class SQLiteRepository:
    def __init__(
        self,
        db_path: str,
        scrapper: Optional["PyroClient"]
    ):
        self.sqlite_logger = Logger("SQLite", "network.log")
        self.db_path = db_path
        self.scrapper = scrapper
        # Connection will be managed per query or we can keep one open.
        # aiosqlite recommends managing connections with context managers usually,
        # but for a service we might want a pool or a persistent connection.
        # For simplicity and to match the 'connected' feel, we'll store the path
        # and connect on demand or keep a connection open.
        # Let's keep a connection open if possible, or just connect per request.
        # Given asyncio, we'll store the connection in self.conn after create()

    @classmethod
    async def create(
        cls,
        path: str = "telerag.db",
        scrapper: "PyroClient" = None
    ) -> "SQLiteRepository":
        self = cls(path, scrapper)
        await self._setup()
        await self.sqlite_logger.info(f"SQLite connected to {path}")
        return self

    async def _get_conn(self) -> aiosqlite.Connection:
        # Helper to get connection, for now just a new connection
        # Ideally we might want a pool or single shared connection for the app lifetime.
        # Let's use a single shared connection for now to avoid locking issues with WAL.
        if not hasattr(self, '_conn'):
             self._conn = await aiosqlite.connect(self.db_path)
             # Enable foreign keys
             await self._conn.execute("PRAGMA foreign_keys = ON;")
        return self._conn

    async def _setup(self) -> None:
        """
        Setup database schema.
        Note: Now we use Alembic for migrations. Use `alembic upgrade head` to apply schema.
        This manual creation is disabled in favor of Alembic.
        """
        pass

    async def create_user(self, user_id: int, name: str) -> None:
        conn = await self._get_conn()
        cursor = await conn.execute("SELECT 1 FROM users WHERE id = ?", (user_id,))
        exists = await cursor.fetchone()
        if exists:
            await self.sqlite_logger.warning(f"User '{user_id}' already exists")
            raise ValueError("User already exists")
        
        await conn.execute("INSERT INTO users (id, name) VALUES (?, ?)", (user_id, name))
        await conn.commit()

    async def delete_user(self, user_id: int) -> list:
        # First get the user to know which channels to unsubscribe
        # In the original logic, it decremented channel subscribers and returned list of channels that were removed (deleted)
        # We need to replicate this logic carefully.
        
        # 1. Get user channels
        user = await self.get_user(user_id) # This will raise ValueError if not found
        channels_to_unsubscribe = []
        
        conn = await self._get_conn()
        
        try:
             # Explicitly start transaction
             await conn.execute("BEGIN")
             async with conn.cursor() as cursor:
                # 2. Iterate channels and decrement/delete
                for channel_id in user.channels:
                    res = await self._decrement_channel(channel_id, cursor)
                    if res:
                        channels_to_unsubscribe.append(channel_id)
                        
                # 3. Delete user
                await cursor.execute("DELETE FROM users WHERE id = ?", (user_id,))
             
             await conn.commit()
        except Exception as e:
            await conn.rollback()
            await self.sqlite_logger.error(f"Error deleting user {user_id}: {e}")
            raise e
        
        return channels_to_unsubscribe

    async def update_user_channels(
        self,
        user_id: int,
        add: Optional[List[int]] = None,
        remove: Optional[List[int]] = None
    ) -> list:
        channels_to_unsubscribe = []
        
        # Verify user exists
        user = await self.get_user(user_id)
        current = set(user.channels)
        to_add = set(add or [])
        to_remove = set(remove or [])
        
        conn = await self._get_conn()
        
        try:
            await conn.execute("BEGIN")
            async with conn.cursor() as cursor:
                # Check all to_add channels exist
                for ch in to_add:
                    await cursor.execute("SELECT 1 FROM channels WHERE id = ?", (ch,))
                    if not await cursor.fetchone():
                        raise ValueError(f"Channel {ch} does not exist")

                # Process additions
                for ch in to_add - current:
                    # Add link
                    await cursor.execute("INSERT OR IGNORE INTO user_channels (user_id, channel_id) VALUES (?, ?)", (user_id, ch))
                    # Increment count
                    await self._increment_channel(ch, cursor)

                # Process removals
                for ch in to_remove & current:
                    # Remove link
                    await cursor.execute("DELETE FROM user_channels WHERE user_id = ? AND channel_id = ?", (user_id, ch))
                    # Decrement count
                    res = await self._decrement_channel(ch, cursor)
                    if res:
                        channels_to_unsubscribe.append(ch)
                        
            # Commit all changes
            await conn.commit()
        except Exception as e:
            await conn.rollback()
            await self.sqlite_logger.error(f"Error updating user channels: {e}")
            raise e
            
        return channels_to_unsubscribe

    async def get_user(self, user_id: int) -> UserModel:
        conn = await self._get_conn()
        conn.row_factory = aiosqlite.Row
        cursor = await conn.execute("SELECT * FROM users WHERE id = ?", (user_id,))
        row = await cursor.fetchone()
        if not row:
            raise ValueError("User not found")
        
        # Get channels
        cursor_ch = await conn.execute("SELECT channel_id FROM user_channels WHERE user_id = ?", (user_id,))
        channels_rows = await cursor_ch.fetchall()
        channel_ids = [r['channel_id'] for r in channels_rows]
        
        # Construct model
        # UserModel expects (id, name, channels)
        # Note: Model field is alias="_id", input arg to constructor is `id`
        return UserModel(
            id=row['id'],
            name=row['name'],
            channels=channel_ids
        )

    async def create_channel(self, channel_id: int, name: str) -> None:
        conn = await self._get_conn()
        cursor = await conn.execute("SELECT 1 FROM channels WHERE id = ?", (channel_id,))
        if await cursor.fetchone():
             await self.sqlite_logger.warning(f"Channel '{channel_id}' already exists. Will not create one.")
             raise ValueError("Channel already exists")
        
        await conn.execute("INSERT INTO channels (id, name, subscribers) VALUES (?, ?, 0)", (channel_id, name))
        await conn.commit()

    async def delete_channel(self, channel_id: int) -> None:
        conn = await self._get_conn()
        conn.row_factory = aiosqlite.Row
        cursor = await conn.execute("SELECT subscribers FROM channels WHERE id = ?", (channel_id,))
        row = await cursor.fetchone()
        if not row:
            raise ValueError("Channel not found")
        
        if row['subscribers'] > 0:
            raise ValueError("Channel has subscribers")
            
        await conn.execute("DELETE FROM channels WHERE id = ?", (channel_id,))
        await conn.commit()

    async def get_channel(self, channel_id: int) -> ChannelModel:
        conn = await self._get_conn()
        conn.row_factory = aiosqlite.Row
        cursor = await conn.execute("SELECT * FROM channels WHERE id = ?", (channel_id,))
        row = await cursor.fetchone()
        if not row:
            raise ValueError("Channel not found")
            
        return ChannelModel(
            id=row['id'],
            name=row['name'],
            subscribers=row['subscribers']
        )

    async def _increment_channel(self, channel_id: int, cursor: aiosqlite.Cursor) -> None:
        await cursor.execute("UPDATE channels SET subscribers = subscribers + 1 WHERE id = ?", (channel_id,))

    async def _decrement_channel(self, channel_id: int, cursor: aiosqlite.Cursor) -> bool:
        to_remove = False
        
        await cursor.execute("SELECT subscribers FROM channels WHERE id = ?", (channel_id,))
        row = await cursor.fetchone()
        if not row:
            return to_remove
            
        subscribers = row['subscribers']
        
        if subscribers <= 1:
            await cursor.execute("DELETE FROM channels WHERE id = ?", (channel_id,))
            to_remove = True
        else:
            await cursor.execute("UPDATE channels SET subscribers = subscribers - 1 WHERE id = ?", (channel_id,))
            
        return to_remove

    async def get_all_channels(self) -> List[ChannelModel]:
        conn = await self._get_conn()
        conn.row_factory = aiosqlite.Row
        cursor = await conn.execute("SELECT * FROM channels")
        rows = await cursor.fetchall()
        
        return [
            ChannelModel(
                id=row['id'],
                name=row['name'],
                subscribers=row['subscribers']
            ) for row in rows
        ]

    async def is_message_indexed(self, channel_id: int, message_id: int) -> bool:
        conn = await self._get_conn()
        cursor = await conn.execute(
            "SELECT 1 FROM indexed_messages WHERE channel_id = ? AND message_id = ?", 
            (channel_id, message_id)
        )
        return await cursor.fetchone() is not None

    async def add_indexed_message(self, channel_id: int, message_id: int) -> None:
        conn = await self._get_conn()
        await conn.execute(
            "INSERT OR IGNORE INTO indexed_messages (channel_id, message_id) VALUES (?, ?)",
            (channel_id, message_id)
        )
        await conn.commit()

    async def get_last_message_id(self, channel_id: int) -> Optional[int]:
        """
        Retrieves the highest message_id indexed for a given channel.
        Returns None if no messages are indexed.
        """
        conn = await self._get_conn()
        cursor = await conn.execute(
            "SELECT MAX(message_id) FROM indexed_messages WHERE channel_id = ?",
            (channel_id,)
        )
        row = await cursor.fetchone()
        return row[0] if row and row[0] is not None else None

    async def get_channels_batch(self, channel_ids: List[int]) -> List[ChannelModel]:
        if not channel_ids:
            return []
            
        conn = await self._get_conn()
        conn.row_factory = aiosqlite.Row
        
        # Safe parameter substitution for "IN (?)"
        placeholders = ",".join("?" * len(channel_ids))
        query = f"SELECT * FROM channels WHERE id IN ({placeholders})"
        
        cursor = await conn.execute(query, tuple(channel_ids))
        rows = await cursor.fetchall()
        
        results = []
        for row in rows:
             results.append(ChannelModel(
                id=row['id'],
                name=row['name'],
                subscribers=row['subscribers']
            ))
        return results

    async def get_indexed_message_ids(self, channel_id: int, message_ids: List[int]) -> Set[int]:
        if not message_ids:
            return set()
            
        conn = await self._get_conn()
        
        placeholders = ",".join("?" * len(message_ids))
        query = f"SELECT message_id FROM indexed_messages WHERE channel_id = ? AND message_id IN ({placeholders})"
        
        # Combine channel_id with the list of message_ids for parameters
        params = (channel_id,) + tuple(message_ids)
        
        cursor = await conn.execute(query, params)
        rows = await cursor.fetchall()
        
        return {row[0] for row in rows}
