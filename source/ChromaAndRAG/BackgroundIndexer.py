import asyncio
import traceback
from source.Logging import Logger
from source.Database.DBHelperSQLite import SQLiteRepository
from source.TelegramMessageScrapper.PyroClient import PyroClient

# We need a way to access embedding logic. 
# For now, we will assume we can pass the RagClient instance 
# or extract the embedding logic. passing RagClient is easier for now.
from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from source.ChromaAndRAG.Rag import RagClient

class BackgroundIndexer:
    def __init__(
        self, 
        rag_client: "RagClient", 
        scrapper: PyroClient, 
        db_helper: SQLiteRepository
    ):
        self.rag_client = rag_client
        self.scrapper = scrapper
        self.db_helper = db_helper
        self.logger = Logger("BackgroundIndexer", "network.log")
        self.running = False
        self._task = None

    async def start(self):
        self.running = True
        self._task = asyncio.create_task(self._loop())
        await self.logger.info("Background Indexer started.")

    async def stop(self):
        self.running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        await self.logger.info("Background Indexer stopped.")

    async def _loop(self):
        while self.running:
            try:
                await self.logger.info("Starting indexing cycle...")
                channels = await self.db_helper.get_all_channels()

                
                for channel in channels:
                    if not self.running: 
                        break
                    
                    await self._process_channel(channel)
                    # Sleep a bit between channels to be nice to Telegram
                    await asyncio.sleep(2) 

                await self.logger.info("Indexing cycle finished. Sleeping for 10 seconds.")
                # Sleep for 10 seconds before next full cycle
                await asyncio.sleep(10) 
            except Exception as e:
                error_trace = traceback.format_exc()
                await self.logger.error(f"Error in indexing loop: {e}\n{error_trace}")
                # Sleep a bit on error to avoid infinite rapid loops
                await asyncio.sleep(60)

    async def _process_channel(self, channel):
        try:
            # Fetch recent messages
            # Get last indexed message ID for this channel
            last_id = await self.db_helper.get_last_message_id(channel.id)
            min_id = last_id if last_id else 0
            
            # Note: fetch currently returns a list of simple dicts/objects
            messages = await self.scrapper.fetch(str(channel.id), min_id=min_id)

            
            # Batch check for already indexed messages
            msg_ids = [msg['post_id'] for msg in messages]
            indexed_ids = await self.db_helper.get_indexed_message_ids(channel.id, msg_ids)

            new_count = 0
            for msg in messages:
                msg_id = msg['post_id']
                text = msg['text']
                
                # Check if already indexed
                if msg_id in indexed_ids:
                    continue
                
                # Index it
                await self._index_message(channel, msg)
                
                # Mark as indexed
                await self.db_helper.add_indexed_message(channel.id, msg_id)
                new_count += 1
            
            if new_count > 0:
                await self.logger.info(f"Indexed {new_count} new messages for channel {channel.name} ({channel.id})")
                
        except Exception as e:
            await self.logger.error(f"Error processing channel {channel.name}: {e}")

    async def _index_message(self, channel, msg):
        # We need to access RagClient's embedding logic.
        # Ideally this logic should be public or extracted.
        # RagClient.chunk_and_encode exist.
        
        msg_id = msg['post_id']
        text = msg['text']
        date = msg.get('date', 0)

        # 1. Chunk and Embed
        # RagClient.chunk_and_encode returns [(chunk_text, embedding), ...]
        embedded_chunks = await self.rag_client.chunk_and_encode(text)
        
        # 2. Add to Chroma. 
        # We will use a SINGLE persistent collection "all_messages" or "global_index"
        # instead of creating per-user collections.
        
        collection = self.rag_client.client.get_or_create_collection("global_index")
        
        from hashlib import sha256
        
        chunk_texts = [e[0] for e in embedded_chunks]
        embeddings = [e[1] for e in embedded_chunks]
        ids = [sha256(f"{channel.id}_{msg_id}_{i}".encode()).hexdigest() for i in range(len(chunk_texts))]
        metadatas = [
            {
                "channel_id": channel.id, 
                "channel_name": channel.name, 
                "message_id": msg_id,
                "date": date
            } 
            for _ in chunk_texts
        ]
        
        if chunk_texts:
            collection.add(
                documents=chunk_texts,
                embeddings=embeddings,
                metadatas=metadatas,
                ids=ids
            )
