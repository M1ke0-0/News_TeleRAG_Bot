from typing import List
from sqlalchemy import Integer, String, Column, Table, ForeignKey, DateTime, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

class Base(DeclarativeBase):
    pass

# Association table for Many-to-Many relationship between User and Channel
user_channels = Table(
    "user_channels",
    Base.metadata,
    Column("user_id", Integer, ForeignKey("users.id", ondelete="CASCADE"), primary_key=True),
    Column("channel_id", Integer, ForeignKey("channels.id", ondelete="CASCADE"), primary_key=True),
)

class User(Base):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String, nullable=False)
    
    # Relationship to channels
    channels: Mapped[List["Channel"]] = relationship(
        secondary=user_channels,
        back_populates="subscribers_list"
    )

class Channel(Base):
    __tablename__ = "channels"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String, nullable=False)
    subscribers: Mapped[int] = mapped_column(Integer, default=0)
    
    # Relationship back to users
    subscribers_list: Mapped[List["User"]] = relationship(
        secondary=user_channels,
        back_populates="channels"
    )

class IndexedMessage(Base):
    __tablename__ = "indexed_messages"

    channel_id: Mapped[int] = mapped_column(ForeignKey("channels.id", ondelete="CASCADE"), primary_key=True)
    message_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    last_updated: Mapped[object] = mapped_column(DateTime, default=func.now())
