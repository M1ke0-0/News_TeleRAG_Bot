from typing import Optional, Dict, Any, Callable, Awaitable
import time
import html

from aiogram.client.default import DefaultBotProperties
from aiogram import Bot, Dispatcher, F, Router, BaseMiddleware
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    Message,
    ReplyKeyboardRemove,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    CallbackQuery,
    BotCommand,
    ReplyKeyboardMarkup,
    KeyboardButton,
    TelegramObject,
    BotCommandScopeDefault,
)

from source.TgUI.States import AddSourceStates
from source.Logging import Logger
from source.Database.DBHelperSQLite import SQLiteRepository
from source.ChromaAndRAG.Rag import RagClient
from source.TelegramMessageScrapper.PyroClient import PyroClient
from source.Models.QueueModels import RagRequest, RagResponse
import asyncio


class ThrottleMiddleware(BaseMiddleware):
    """
    Middleware для защиты от спама.
    Ограничивает количество сообщений от пользователя.
    """
    
    def __init__(self, rate_limit: float = 1.0, max_requests: int = 5, window: float = 10.0):
        """
        Args:
            rate_limit: Минимальный интервал между сообщениями (секунды)
            max_requests: Максимум запросов в окне
            window: Размер окна (секунды)
        """
        self.rate_limit = rate_limit
        self.max_requests = max_requests
        self.window = window
        self.user_requests: Dict[int, list] = {}
    
    async def __call__(
        self,
        handler: Callable[[TelegramObject, Dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: Dict[str, Any]
    ) -> Any:
        # Получаем user_id
        user_id = None
        if hasattr(event, 'from_user') and event.from_user:
            user_id = event.from_user.id
        elif hasattr(event, 'message') and event.message and event.message.from_user:
            user_id = event.message.from_user.id
        
        if user_id is None:
            return await handler(event, data)
        
        current_time = time.time()
        
        # Инициализация или очистка старых запросов
        if user_id not in self.user_requests:
            self.user_requests[user_id] = []
        
        # Удаляем запросы старше окна
        self.user_requests[user_id] = [
            t for t in self.user_requests[user_id] 
            if current_time - t < self.window
        ]
        
        # Проверяем rate limit
        if len(self.user_requests[user_id]) >= self.max_requests:
            # Слишком много запросов
            if isinstance(event, Message):
                await event.answer(
                    "⏳ <b>Слишком много запросов!</b>\n"
                    f"Подождите {int(self.window - (current_time - self.user_requests[user_id][0]))} сек."
                )
            elif isinstance(event, CallbackQuery):
                await event.answer("⏳ Слишком много запросов! Подождите.", show_alert=True)
            return None
        
        # Проверяем минимальный интервал
        if self.user_requests[user_id]:
            last_request = self.user_requests[user_id][-1]
            if current_time - last_request < self.rate_limit:
                # Слишком быстро
                return None  # Молча игнорируем
        
        # Добавляем текущий запрос
        self.user_requests[user_id].append(current_time)
        
        return await handler(event, data)


class BotApp:
    def __init__(
        self, token: str,
        db_helper: Optional[SQLiteRepository],
        scrapper: Optional[PyroClient],
        rag: RagClient
    ):
        self.telegram_ui_logger = Logger("TelegramUI", "network.log")
        self.bot = Bot(
            token=token,
            default=DefaultBotProperties(
                parse_mode="HTML",
            )
        )
        self.dispatcher = Dispatcher(storage=MemoryStorage())
        self.router = Router()
        
        # Защита от спама: макс 5 сообщений за 10 сек, минимум 0.5 сек между
        self.router.message.middleware(ThrottleMiddleware(rate_limit=0.5, max_requests=5, window=10.0))
        self.router.callback_query.middleware(ThrottleMiddleware(rate_limit=0.3, max_requests=10, window=10.0))
        
        self.dispatcher.include_router(self.router)
        self.__include_handlers()

        self.db_helper = db_helper
        self.RagClient = rag
        self.Scrapper = scrapper

    def include_db(self, db_helper: SQLiteRepository):
        if self.db_helper is None:
            self.db_helper = db_helper

    def __include_handlers(self):
        # --- Commands ---
        self.router.message.register(self.__start_handler, F.text == "/start")
        self.router.message.register(self.__licence_handler, F.text == "/licence")
        self.router.message.register(self.__end_handler, F.text == "/end")
        
        # --- Callbacks ---
        self.router.callback_query.register(self.__main_menu_callback, F.data == "main_menu")
        self.router.callback_query.register(self.__my_channels_callback, F.data == "my_channels")
        self.router.callback_query.register(self.__add_source_callback, F.data == "add_source")
        self.router.callback_query.register(self.__help_callback, F.data == "help")
        self.router.callback_query.register(self.__inline_action_handler) # Catch-all for other callbacks
        
        # --- Universal Message Handler (Smart Intent) ---
        self.router.message.register(self.__universal_message_handler)

    async def __start_handler(self, message: Message, state: FSMContext):
        await state.clear()
        await self.telegram_ui_logger.info(f"User {message.from_user.id} started the bot.")
        
        # Экранируем имя, чтобы теги в нике не сломали HTML
        safe_name = html.escape(message.from_user.first_name)
        
        text = (
            f"👋 <b>Привет, {safe_name}!</b>\n\n"
            "Я — <b>TeleRAG</b>, твой умный новостной ассистент.\n"
            "Я читаю твои каналы и отвечаю на вопросы по ним.\n\n"
            "🔻 <b>Как мной пользоваться:</b>\n"
            "• <b>Просто напиши вопрос</b> — я поищу ответ в новостях.\n"
            "• <b>Отправь ссылку или юзернейм</b> (например @durov) — я добавлю канал.\n"
            "• <b>Перешли сообщение</b> из канала — я тоже его добавлю."
        )
        await message.answer(text, reply_markup=self.__get_main_keyboard())

    async def __licence_handler(self, message: Message):
        text = (
            "📜 <b>Лицензия AGPL v3</b>\n"
            "Исходный код открыт и доступен.\n\n"
            "https://www.gnu.org/licenses/agpl-3.0.txt"
        )
        await message.answer(text)

    async def __end_handler(self, message: Message):
        await message.answer(
            "⚠️ <b>Удаление аккаунта</b>\n"
            "Вы успешно вышли из сервиса. Все ваши подписки и данные удалены.",
            reply_markup=ReplyKeyboardRemove()
        )
        try:
            channels = await self.db_helper.delete_user(message.from_user.id)
            for channel in channels:
                await self.Scrapper.unsubscribe_from_channel(channel)
        except Exception as e:
            await self.telegram_ui_logger.error(f"Error deleting user: {e}")

    def __get_main_keyboard(self):
        return InlineKeyboardMarkup(inline_keyboard=[
            [
                InlineKeyboardButton(text="📂 Мои каналы", callback_data="my_channels"),
                InlineKeyboardButton(text="➕ Добавить", callback_data="add_source")
            ],
            [
                InlineKeyboardButton(text="ℹ️ Помощь / Лицензия", callback_data="help")
            ]
        ])

    async def __main_menu_callback(self, call: CallbackQuery, state: FSMContext):
        await state.clear()
        await call.message.edit_text(
            "🏠 <b>Главное меню</b>",
            reply_markup=self.__get_main_keyboard()
        )

    async def __help_callback(self, call: CallbackQuery):
        text = (
            "📜 <b>Лицензия AGPL v3</b>\n"
            "Исходный код открыт и доступен.\n\n"
            "💡 <b>Советы:</b>\n"
            "- Чтобы добавить канал, просто перешли пост из него сюда.\n"
            "- Чтобы найти новость, просто спроси, например: 'Что с биткоином?'"
        )
        await call.message.edit_text(
            text,
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔙 Назад", callback_data="main_menu")]
            ])
        )

    async def __add_source_callback(self, call: CallbackQuery, state: FSMContext):
        await call.message.edit_text(
            "➕ <b>Добавление источника</b>\n\n"
            "Просто отправь мне:\n"
            "1. Ссылку (t.me/durov)\n"
            "2. Юзернейм (@durov)\n"
            "3. Или <b>перешли сообщение</b> из канала.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔙 Назад", callback_data="main_menu")]
            ])
        )
        # We don't strictly NEED a state because universal handler catches intents,
        # but setting state helps validiation context if needed.
        # But for "Smart Intent", we want it to work ALWAYS.
        # So let's NOT set a blocking state, just let universal handler work.

    async def __my_channels_callback(self, call: CallbackQuery):
        await call.answer()
        try:
            await self.__remove_command_handler(call.message, is_callback=True)
        except Exception as e:
            await self.telegram_ui_logger.error(f"Error in my_channels: {e}")
            await call.message.answer("Произошла ошибка при загрузке каналов.")

    async def __universal_message_handler(self, message: Message):
        if message.from_user.id == self.bot.id: return
        
        user_id = message.from_user.id
        text = message.text or ""
        
        # 0. Ensure user exists
        try:
             await self.db_helper.create_user(user_id, message.from_user.first_name or "Unknown")
        except ValueError:
             pass 

        # 1. Intent: Forwarded Message (Add Channel)
        if message.forward_from_chat and message.forward_from_chat.type == "channel":
            await self.__handle_add_channel_intent(message, str(message.forward_from_chat.id))
            return

        # 2. Intent: Channel Link or Username (Add Channel)
        import re
        # Regex for t.me links, @usernames, or just usernames
        link_pattern = re.compile(r"(https://)?t\.me/[\w\d_]+|@[\w\d_]+|(https://)?t\.me/\+[\w\d_]+")
        
        # If message is SHORT and looks like a link -> Add Intent
        # If message is LONG and contains a link -> Search Intent (e.g. "What does t.me/durov say?")
        is_link = bool(link_pattern.match(text.strip()))
        if is_link and len(text.split()) < 3: # Simple heuristic
            await self.__handle_add_channel_intent(message, text.strip())
            return
            
        # 3. Intent: Search (Default)
        await self.__handle_search_intent(message)

    async def __handle_add_channel_intent(self, message: Message, identifier: str):
        msg = await message.answer(f"⏳ <b>Проверяю канал:</b> {identifier}...")
        
        # Clean identifier if needed (handled by scrapper usually)
        channel_info = await self.Scrapper.subscribe_to_channel(identifier)
        
        if channel_info["status"] in ["success", "already_subscribed"]:
            try:
                await self.db_helper.create_channel(
                    channel_info["channel_id"],
                    channel_info["channel_name"]
                )
            except ValueError: pass
            
            await self.db_helper.update_user_channels(
                message.from_user.id,
                add=[int(channel_info["channel_id"])]
            )
            
            # Экранируем название канала, чтобы теги в нем не сломали разметку
            safe_channel_name = html.escape(channel_info['channel_name'])
            
            await msg.edit_text(
                f"✅ <b>Успешно!</b> Канал <a href='t.me/{safe_channel_name}'>{safe_channel_name}</a> добавлен.\n"
                "Теперь я буду индексировать новости оттуда.",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text="🔙 В меню", callback_data="main_menu")]
                ])
            )
        else:
            reason = channel_info.get("description", "Ошибка")
            await msg.edit_text(
                f"❌ <b>Не удалось добавить канал.</b>\nПричина: {reason}",
                reply_markup=self.__get_main_keyboard()
            )

    async def __handle_search_intent(self, message: Message):
        try:
            user = await self.db_helper.get_user(message.from_user.id)
            if not user.channels:
                 await message.answer(
                     "📭 <b>У вас нет подписок.</b>\n"
                     "Я не могу ничего искать, пока вы не добавите хотя бы один канал.\n"
                     "Пришлите мне ссылку или перешлите пост!",
                     reply_markup=self.__get_main_keyboard()
                 )
                 return
        except ValueError:
             # Should not happen due to create_user in universal handler, but safety check
             return

        # Отправляем placeholder-сообщение и сохраняем его ID для стриминга
        placeholder_msg = await message.answer("🔎 <b>Ищу ответ в новостях...</b>")
        
        self.RagClient.request_queue.put_nowait(RagRequest(
            user_id=message.from_user.id,
            request_text=message.text or message.caption, # Support captions for photos/video
            channel_ids=user.channels,
            message_id=placeholder_msg.message_id  # Для редактирования при стриминге
        ))

    # --- Legacy / Helper Methods Adjusted ---

    async def __get_channels_internal(self, user_id: int) -> list:
        try:
            user = await self.db_helper.get_user(user_id)
            if not user.channels:
                return []
                
            channels = await self.db_helper.get_channels_batch(user.channels)
            return [{"id": ch.id, "name": ch.name} for ch in channels]
        except ValueError:
            return []

    async def __remove_command_handler(self, message: Message, is_callback: bool = False):
        user_id = message.from_user.id if not is_callback else message.chat.id
        # Note: Message in callback has chat.id same as user usually in private chats
        
        channels = await self.__get_channels_internal(user_id)
        if not channels:
            text = "📭 <b>Список каналов пуст.</b>"
            if is_callback:
                if isinstance(message, Message): # It's actually a message object attached to callback
                     await message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 Назад", callback_data="main_menu")]]))
                else: 
                     # Should usually be called with call.message
                     pass
            else:
                await message.answer(text)
            return
            
        await self.__send_paginated_channels(message if not is_callback else message, channels, page=1, is_edit=is_callback)

    async def __send_paginated_channels(self, message: Message, channels, page: int, is_edit: bool = False):
        items_per_page = 5
        start = (page - 1) * items_per_page
        end = start + items_per_page
        current_page_channels = channels[start:end]

        inline_keyboard = [
            [
                InlineKeyboardButton(
                    text=f"❌ {channel['name']}",
                    callback_data=f"usr:{message.chat.id} rm:{channel['id']}"
                )
            ]
            for channel in current_page_channels
        ]

        navigation_buttons = []
        if page > 1:
            navigation_buttons.append(InlineKeyboardButton(text="⬅️", callback_data=f"page:{page - 1}"))
        if end < len(channels):
            navigation_buttons.append(InlineKeyboardButton(text="➡️", callback_data=f"page:{page + 1}"))
        
        if navigation_buttons:
            inline_keyboard.append(navigation_buttons)
            
        inline_keyboard.append([InlineKeyboardButton(text="🔙 В меню", callback_data="main_menu")])

        markup = InlineKeyboardMarkup(inline_keyboard=inline_keyboard)
        text = "📂 <b>Ваши каналы</b>\nНажмите, чтобы удалить:"

        if is_edit:
            await message.edit_text(text, reply_markup=markup)
        else:
            await message.answer(text, reply_markup=markup)

    async def __inline_action_handler(self, callback_query: CallbackQuery):
        # Catch-all for pagination and removal
        callback_data = callback_query.data
        
        if callback_data.startswith("usr:"):
            # Removal logic
            try:
                msg_chat_id = callback_query.message.chat.id
                usr_str, channel_str = callback_data.split(" ")
                # usr_str like "usr:123", channel_str like "rm:456"
                user_id = int(usr_str.split(":")[1])
                channel_id = int(channel_str.split(":")[1])
                
                # Check permission (simple check)
                if user_id != callback_query.from_user.id:
                    await callback_query.answer("⛔ Не ваша кнопка!")
                    return

                channels = await self.db_helper.update_user_channels(user_id, remove=[channel_id])
                for ch_id in channels:
                    await self.Scrapper.unsubscribe_from_channel(ch_id)
                
                await callback_query.answer("🗑 Канал удален")
                # Refresh list
                await self.__remove_command_handler(callback_query.message, is_callback=True)
                
            except Exception as e:
                print(e)
                await callback_query.answer("Ошибка удаления")
                
        elif callback_data.startswith("page:"):
            page = int(callback_data.split(":")[1])
            channels = await self.__get_channels_internal(callback_query.from_user.id)
            await self.__send_paginated_channels(callback_query.message, channels, page, is_edit=True)
            await callback_query.answer()

    async def _response_loop(self):
        from source.Models.QueueModels import RagStreamChunk
        
        while True:
            response = await self.RagClient.response_queue.get()
            if response is None:
                continue
            
            # Обработка стрим-чанков (промежуточные обновления)
            if isinstance(response, RagStreamChunk):
                try:
                    await self.bot.edit_message_text(
                        chat_id=response.user_id,
                        message_id=response.message_id,
                        text=f"🤖 <b>Генерирую ответ...</b>\n\n{response.chunk_text}",
                    )
                except Exception:
                    # Игнорируем ошибки (rate limit или если сообщение не изменилось)
                    # Можно добавить retry или логику фоллбэка, но для стрима это не критично
                    pass
            
            # Финальный ответ — редактируем placeholder
            elif isinstance(response, RagResponse):
                try:
                    final_text = f"🤖 <b>Ответ:</b>\n\n{response.response_text}"
                    if response.message_id:
                        await self.bot.edit_message_text(
                            chat_id=response.user_id,
                            message_id=response.message_id,
                            text=final_text,
                        )
                    else:
                        await self.bot.send_message(
                            response.user_id,
                            final_text,
                        )
                except Exception:
                    # Fallback: Если HTML некорректен или другая ошибка разметки
                    # Пробуем отправить чистый текст без parse_mode
                    try:
                        fallback_text = f"🤖 Ответ (без форматирования):\n\n{response.response_text}"
                        await self.telegram_ui_logger.warning("Failed to send HTML response. Falling back to plain text.")
                        
                        if response.message_id:
                            await self.bot.edit_message_text(
                                chat_id=response.user_id,
                                message_id=response.message_id,
                                text=fallback_text,
                                parse_mode=None
                            )
                        else:
                            await self.bot.send_message(
                                response.user_id,
                                fallback_text,
                                parse_mode=None
                            )
                    except Exception as e:
                         await self.telegram_ui_logger.error(f"Failed to send response even in plain text: {e}")

    async def start(self):
        self._response_task = asyncio.create_task(self._response_loop())
        await self.bot.delete_webhook(drop_pending_updates=True) # Skip old updates

        # Updates commands list to remove deprecated ones
        commands = [
            BotCommand(command="start", description="Запустить бота"),
            BotCommand(command="licence", description="Лицензия"),
            BotCommand(command="end", description="Удалить аккаунт"),
        ]
        await self.bot.set_my_commands(commands, scope=BotCommandScopeDefault())

        await self.dispatcher.start_polling(self.bot)

    async def stop(self):
        if self._response_task:
            self._response_task.cancel()
        await self.bot.session.close()
