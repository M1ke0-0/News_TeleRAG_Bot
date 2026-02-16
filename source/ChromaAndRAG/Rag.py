import asyncio
import re
import traceback
from datetime import datetime
from hashlib import sha256
from typing import List, Optional, Dict, Union

import numpy as np
from chromadb import HttpClient
from openai import AsyncOpenAI
from sentence_transformers import SentenceTransformer

from source.ChromaAndRAG.process_text import preprocess_text
from source.Logging import Logger
from source.Models.QueueModels import RagRequest, RagResponse, RagStreamChunk


class RagClient:
    def __init__(
            self,
            host: str,
            port: int,
            n_result: int,
            model: str,
            mistral_api_key: str,
            mistral_model: str):
        self.rag_logger = Logger("RAG_module", "network.log")
        self.client = HttpClient(
            port=port,
            host=host,
            ssl=False,
            headers=None
        )
        self.request_queue: asyncio.Queue[RagRequest] = asyncio.Queue()
        self.response_queue: asyncio.Queue[Union[RagResponse, RagStreamChunk]] = asyncio.Queue()

        self.SentenceTransformer = SentenceTransformer(model)
        self.n_result = n_result
        self.mistral_client = AsyncOpenAI(
            base_url="https://openrouter.ai/api/v1",
            api_key=mistral_api_key,
        )
        self.mistral_model_str = mistral_model
        self.running = True
        self._query_task: Optional[asyncio.Task] = None
        self._data_task: Optional[asyncio.Task] = None
        
        # Кэш эмбеддингов для ускорения повторных запросов
        self._embedding_cache: Dict[str, np.ndarray] = {}
        self._cache_max_size = 500

    def warmup(self):
        """Прогрев модели при старте для ускорения первого запроса."""
        _ = self.SentenceTransformer.encode("прогрев модели", normalize_embeddings=True)
        return self

    def _get_cached_embedding(self, query: str) -> np.ndarray:
        """Получить эмбеддинг из кэша или вычислить."""
        if query in self._embedding_cache:
            return self._embedding_cache[query]
        
        embedding = self.SentenceTransformer.encode(query, normalize_embeddings=True)
        
        # Ограничиваем размер кэша (FIFO)
        if len(self._embedding_cache) >= self._cache_max_size:
            oldest_key = next(iter(self._embedding_cache))
            del self._embedding_cache[oldest_key]
        
        self._embedding_cache[query] = embedding
        return embedding

    async def chunk_and_encode(self, text: str, max_chunk_size: int = 512):
        """
        Splits the text into chunks of a specified size and encodes them using a SentenceTransformer model.
        """  # noqa
        sentences = re.split(r"(?<=[.!?])\s+", text)
        chunks = []
        current_chunk = []

        for sentence in sentences:
            if sum(
                len(s) for s in current_chunk
            ) + len(sentence) <= max_chunk_size:
                current_chunk.append(sentence)
            else:
                chunks.append(" ".join(current_chunk))
                current_chunk = [sentence]

        if current_chunk:
            chunks.append(" ".join(current_chunk))
        embedded_chunks = []

        for chunk in chunks:
            # CPU-bound: run in thread
            embedding = await asyncio.to_thread(
                self.SentenceTransformer.encode, chunk, normalize_embeddings=True
            )
            embedded_chunks.append((chunk, embedding))

        return embedded_chunks





    async def _process_requests(self):
        """Process requests from the queue."""
        await self.rag_logger.debug("Starting _process_requests loop")
        while True:
            try:
                request: RagRequest = await self.request_queue.get()
                await self.rag_logger.debug(f"Retrieved task from queue: {request}")
                
                if request is None:
                    continue

                # 1. Fix for NoneType crash (Images/Files)
                if not request.request_text:
                    self.response_queue.put_nowait(RagResponse(
                        user_id=request.user_id,
                        response_text="⚠️ <b>Ошибка:</b> Я не умею читать картинки или файлы, только текст.",
                        message_id=request.message_id
                    ))
                    continue

                # 2. Timeout Wrapper (Fix for Hangs)
                try:
                    response_text = await asyncio.wait_for(
                        self._process_and_query(
                            user_id=request.user_id,
                            request=request.request_text,
                            channel_ids=request.channel_ids,
                            message_id=request.message_id
                        ),
                        timeout=45.0  # 45 seconds timeout
                    )
                except asyncio.TimeoutError:
                    response_text = "⏱️ <b>Время вышло:</b> Нейросеть задумалась слишком надолго. Пожалуйста, повторите вопрос."
                    await self.rag_logger.error(f"Timeout processing request for user {request.user_id}")
                
                self.response_queue.put_nowait(RagResponse(
                    user_id=request.user_id,
                    response_text=response_text,
                    message_id=request.message_id
                ))

            except Exception as e:
                # 3. Global Exception Handler (Keep worker alive)
                error_message = ''.join(
                    traceback.format_exception(type(e), e, e.__traceback__))
                await self.rag_logger.error(f"Critical error in request loop: {error_message}")
                
                # Try to inform user if possible
                try:
                    if 'request' in locals() and request:
                         self.response_queue.put_nowait(RagResponse(
                            user_id=request.user_id,
                            response_text="❌ Произошла внутренняя ошибка. Мы уже чиним.",
                            message_id=request.message_id
                        ))
                except:
                    pass

    async def _insert_data_in_chroma(
        self,
        user_id: int,
        texts: List[str]
    ):
        await self.rag_logger.debug(f"Inserting data into ChromaDB for user_id: {user_id}")
        self.collection = self.client.get_or_create_collection(
            name=f"col_{user_id}")
        await self.rag_logger.debug(f"Collection created/retrieved: col_{user_id}")

        self.collection.add(
            documents=texts,
            metadatas=[{"user_id": user_id}] * len(texts),
            ids=[sha256(text.encode()).hexdigest() for text in texts]
        )
        await self.rag_logger.debug(f"Data inserted into collection: {texts}")

    async def _process_and_query(
        self, 
        user_id: int, 
        request: str, 
        channel_ids: list,
        message_id: Optional[int] = None
    ):
        try:
            # Filter by channel_ids
            if not channel_ids:
                 return "Нет доступных источников для ответа."

            where_clause = {"channel_id": {"$in": channel_ids}}
            if len(channel_ids) == 1:
                where_clause = {"channel_id": channel_ids[0]}

            # Calculate embedding
            query_emb = await asyncio.to_thread(
                self._get_cached_embedding, request
            )

            # 4. Offload Blocking Chroma Calls to Thread
            def _chroma_search():
                collection = self.client.get_or_create_collection("global_index")
                return collection.query(
                    query_embeddings=[query_emb],
                    n_results=self.n_result,
                    where=where_clause,
                    include=["metadatas", "documents", "distances", "embeddings"]
                )

            results = await asyncio.to_thread(_chroma_search)
            
            # Prepare the response text
            responses_text = []
            
            # Deduplication Setup - быстрый хэш-фильтр вместо cosine_similarity
            unique_candidates = []
            seen_hashes = set()  # Быстрый хэш вместо тяжёлого cosine_similarity
            
            if results["documents"] and results["documents"][0]:
                 # Threshold для фильтрации нерелевантных результатов
                 # Реальные distances для этой модели: 1.0-1.5 = релевантно
                 THRESHOLD = 1.5  # Пропускаем документы с distance < 1.5

                 docs = results["documents"][0]
                 metas = results["metadatas"][0]
                 dists = results["distances"][0]
                 
                 # Логирование для отладки
                 await self.rag_logger.debug(f"Query: '{request}', Found {len(docs)} docs, distances: {dists[:5]}")
                 
                 for i in range(len(docs)):
                     doc = docs[i]
                     meta = metas[i] if metas[i] else {}
                     dist = dists[i]
                     
                     if dist >= THRESHOLD:
                         continue
                     
                     # Быстрая дедупликация по хэшу первых 100 символов
                     doc_hash = hash(doc[:100].strip().lower())
                     if doc_hash in seen_hashes:
                         continue
                     seen_hashes.add(doc_hash)
                     
                     # Get date
                     ts = meta.get('date', 0)
                     # Valid candidates
                     unique_candidates.append({
                         'doc': doc,
                         'meta': meta,
                         'dist': dist,
                         'ts': ts
                     })

            # Сортировка: СНАЧАЛА по релевантности (distance), потом по дате
            # Это гарантирует что наиболее релевантные документы будут первыми
            unique_candidates.sort(key=lambda x: (x['dist'], -x['ts']))
            
            for c in unique_candidates:
                doc = c['doc']
                meta = c['meta']
                ts = c['ts']
                
                date_str = "Неизвестно"
                if ts > 0:
                    date_str = datetime.fromtimestamp(ts).strftime('%Y-%m-%d %H:%M')
                
                chan_name = meta.get('channel_name', 'Unknown')
                responses_text.append(f"[{date_str}] В {chan_name}: {doc}\n")
                # await self.rag_logger.debug(f"Added doc ({date_str}): {doc[:30]}...")
            
            if not responses_text:
                return "К сожалению, в ваших каналах не найдено информации по этому вопросу."

            context_str = "".join(responses_text)

            # Стриминг ответа от LLM
            full_response = ""
            last_update_time = asyncio.get_event_loop().time()
            UPDATE_INTERVAL = 0.8  # Секунды между обновлениями (Telegram rate limit)
            
            stream = await self.mistral_client.chat.completions.create(
                extra_headers={},
                extra_body={},
                model=self.mistral_model_str,
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "Ты — строгий новостной аналитик. Твоя задача — отвечать на вопросы **ИСКЛЮЧИТЕЛЬНО** на основе предоставленного контекста. "
                            "ЗАПРЕЩЕНО использовать собственные знания или отвечать на общие вопросы (например, 'сколько будет 2+2'), если ответа нет в тексте. "
                            "Если информации нет в контексте — отвечай строго: 'В проанализированных каналах нет информации по этому вопросу'. "
                            "Не выдумывай факты. Формат ответа: 'В <канал>: <суть>'."
                        )
                    },
                    {
                        "role": "user",
                        "content": f"Вопрос: {request}. Контекст: {context_str}\n",
                    }
                ],
                stream=True  # Включаем стриминг
            )

            async for chunk in stream:
                if chunk.choices and chunk.choices[0].delta.content:
                    full_response += chunk.choices[0].delta.content
                    
                    # Отправляем обновление не чаще чем раз в UPDATE_INTERVAL
                    current_time = asyncio.get_event_loop().time()
                    if current_time - last_update_time >= UPDATE_INTERVAL:
                        # Отправляем промежуточный чанк
                        from source.Models.QueueModels import RagStreamChunk
                        if message_id:
                            self.response_queue.put_nowait(RagStreamChunk(
                                user_id=user_id,
                                message_id=message_id,
                                chunk_text=full_response + "▌",  # Курсор печати
                                is_final=False
                            ))
                        last_update_time = current_time

            return full_response

        except Exception as e:
            # Show error to user in console (for API limits etc)
            # print(f"[RAG Error] {e}") 
            error_message = ''.join(traceback.format_exception(type(e), e, e.__traceback__))
            await self.rag_logger.error(f"Error in processing and querying: {error_message}")
            return f"Произошла ошибка при обращении к нейросети: {e}"

    async def _expand_query(self, query: str) -> str:
        """
        Expands the user query with synonyms and related context using LLM.
        """
        try:
            response = await self.mistral_client.chat.completions.create(
                model=self.mistral_model_str,
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "You are a search query optimizer for a Russian Telegram news bot. "
                            "Your task is to expand the user's short query with relevant synonyms, "
                            "contextual keywords, and related entities to improve vector search recall. "
                            "Output ONLY the expanded keywords/sentences string in Russian. "
                            "Do not answer the question. Just expand it for search."
                            "Example: 'Сбой' -> 'Сбой телеграм, проблемы с интернетом, авария, не работает'"
                            "Example: 'Трамп' -> 'Политика, Трамп, выборы США, заявления президента'"
                        )
                    },
                    {
                        "role": "user",
                        "content": query
                    }
                ],
                temperature=0.3,
                max_tokens=100
            )
            expanded = response.choices[0].message.content.strip()
            # Safety: if expansion is empty or weird, fallback to original
            if not expanded or len(expanded) < len(query):
                 return query
            
            # Combine original + expanded for maximum recall
            return f"{query} {expanded}"
        except Exception as e:
            await self.rag_logger.warning(f"Query expansion failed: {e}")
            return query

    async def start_rag(self):
        """
        Starts the RAG client by creating a task for the data loop and query loop.
        """
        self._request_queue = asyncio.create_task(self._process_requests())

    async def stop_rag(self):
        """
        Stops the RAG client by cancelling the tasks.
        """
        self._request_queue.cancel()
        try:
            await self._request_queue
        except asyncio.CancelledError:
            pass
