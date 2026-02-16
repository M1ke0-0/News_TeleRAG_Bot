from dataclasses import dataclass
from typing import List, Optional


@dataclass
class RagRequest:
    """Запрос в RAG систему от пользователя."""
    user_id: int
    request_text: str
    channel_ids: List[int]
    message_id: Optional[int] = None  # ID сообщения для редактирования (стриминг)


@dataclass
class RagResponse:
    """Финальный ответ от RAG системы."""
    user_id: int
    response_text: str
    message_id: Optional[int] = None  # ID сообщения для редактирования
    is_final: bool = True  # True = конец стрима


@dataclass
class RagStreamChunk:
    """Промежуточный чанк для стриминга."""
    user_id: int
    message_id: int  # ID сообщения в Telegram для редактирования
    chunk_text: str  # Накопленный текст
    is_final: bool = False  # True = последний чанк
