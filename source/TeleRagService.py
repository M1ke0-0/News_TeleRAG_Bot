import asyncio

from source.Logging import Logger, LoggerComposer
from source.Database.DBHelperSQLite import SQLiteRepository
from source.TgUI.BotApp import BotApp
from source.ChromaAndRAG.Rag import RagClient
# from source.TelegramMessageScrapper.Base import Scrapper

from source.TelegramMessageScrapper.PyroClient import PyroClient

from source.DynamicConfigurationLoading import TGConfig
from source.ChromaAndRAG.BackgroundIndexer import BackgroundIndexer


class TeleRagService:
    """
    The Tele rag Service class is responsible for managing the Telegram message scrapper and the RAG client.
    It handles the initialization, updating, and querying of channels and messages.
    """

    def __init__(self, settings: TGConfig):
        self.settings = settings
        self.logger_composer = LoggerComposer(
            loglevel=settings.LOG_LEVEL,
        )
        self.tele_rag_logger = Logger("TeleRag", "network.log")
        self.Scrapper = PyroClient(
            api_id=settings.PYRO_API_ID,
            api_hash=settings.PYRO_API_HASH,
            history_limit=settings.PYRO_HISTORY_LIMIT,
        )
        self.RagClient = RagClient(
            host=settings.RAG_HOST,
            port=settings.RAG_PORT,
            n_result=settings.RAG_N_RESULT,
            model=settings.SENTENCE_TRANSFORMER_MODEL,
            mistral_api_key=settings.MISTRAL_API_KEY,
            mistral_model=settings.MISTRAL_API_MODEL,
        ).warmup()  # Прогрев модели для ускорения первого запроса

        self.db_helper = None

        self.BotApp = BotApp(
            token=settings.AIOGRAM_API_KEY,
            rag=self.RagClient,
            scrapper=self.Scrapper,
            db_helper=self.db_helper,
        )
        self.logger_composer.set_level_if_not_set()
        self.stop_event = asyncio.Event()
        self.register_stop_signal_handler()
        self.BackgroundIndexer = None

    async def start(self):
        await self.__create_db(self.settings)
        
        self.BackgroundIndexer = BackgroundIndexer(
            rag_client=self.RagClient,
            scrapper=self.Scrapper,
            db_helper=self.db_helper
        )
        
        await self.tele_rag_logger.info("Starting TeleRagService...")
        await self.RagClient.start_rag()
        await self.Scrapper.scrapper_start()
        await self.BackgroundIndexer.start()
        await self.BotApp.start()

    async def idle(self):
        await self.tele_rag_logger.info(
            "Waiting for stop signal... Press Ctrl+C to stop.")
        await self.stop_event.wait()
        await self.tele_rag_logger.info(
            "Stop signal received. Stopping TeleRagService...")
        await self.Scrapper.scrapper_stop()
        if self.BackgroundIndexer:
            await self.BackgroundIndexer.stop()
        # await self.RagClient.stop()
        await self.BotApp.stop()
        self.stop_event.clear()
        await self.tele_rag_logger.info("TeleRagService stopped.")

    def __stop_signal_handler(self):
        self.stop_event.set()

    def register_stop_signal_handler(self):
        """
        Register a signal handler for stopping the service.
        """
        import signal
        loop = asyncio.get_event_loop()
        loop.add_signal_handler(signal.SIGTERM, self.__stop_signal_handler, )
        loop.add_signal_handler(signal.SIGINT, self.__stop_signal_handler, )

    async def __create_db(self, settings: TGConfig):
        self.db_helper = await SQLiteRepository.create(
            path=settings.SQLITE_DB_PATH,
            # scrapper=self.Scrapper
        )
        self.BotApp.include_db(self.db_helper)
        del self.settings
