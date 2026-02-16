import asyncio
import re

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyrogram import Client, errors


class PyroClient:
    def __init__(self, api_id: int, api_hash: str, history_limit: int):
        from pyrogram import Client
        self.pyro_client = Client(
            name="TELERAGICH-Scrapper",
            api_id=api_id,
            api_hash=api_hash
        )
        self.message_hist_limit = history_limit

    async def scrapper_start(self):
        await self.pyro_client.start()

    async def scrapper_stop(self):
        await self.pyro_client.stop()

    async def subscribe_to_channel(
        self,
        channel_identifier: str
    ) -> dict:
        """
        Subscribes to a channel by username, ID, or invitation link.
        Handles:
        - If the user is already subscribed → returns "already_subscribed".
        - If the subscription is successful → returns "success" with channel
            ID and name.
        - If a request for approval is sent → returns "request_sent".
        - If the channel is private and inaccessible → returns "prvt_chnl".
        - If an error occurs → returns "error".
        """
        result = {
            "status": "",
            "description": "",
            "channel_id": None,
            "channel_name": None
            }

        invite_match = re.match(r"https://t\.me/\+(\w+)",
                                channel_identifier)
        normal_link_match = re.match(
            r"https://t\.me/([\w\d_]+)", channel_identifier)

        if invite_match:
            channel_identifier = f"t.me/+{invite_match.group(1)}"
        elif normal_link_match:
            channel_identifier = normal_link_match.group(1)
        elif channel_identifier.isdigit():
            if not channel_identifier.startswith("-100"):
                channel_identifier = f"-100{channel_identifier}"

        if not invite_match:
            from pyrogram import errors
            try:
                chat = await self.pyro_client.get_chat(channel_identifier)
                await self.pyro_client.get_chat_member(
                    channel_identifier,
                    "me")
                result["status"] = "already_subscribed"
                result["description"] = \
                    f"Already subscribed to {channel_identifier}"
                result["channel_id"] = chat.id
                result["channel_name"] = chat.title
                return result
            except errors.UserNotParticipant:
                pass
            except errors.UsernameInvalid:
                pass
            except errors.PeerIdInvalid:
                result["status"] = "error"
                result["description"] = \
                    "Invalid channel ID. Make sure it's correct."
                return result
            except errors.ChannelPrivate:
                result["status"] = "private_channel"
                result["description"] = \
                    "The channel is private " + \
                    "and cannot be accessed directly by ID." + \
                    "Please provide an invite link."
                return result
            except Exception as e:
                result["status"] = "error"
                result["description"] = \
                    f"Error checking subscription: {str(e)}"
                return result

            try:
                from pyrogram import errors # Need execution time import for exceptions if used for catching
                # Actually, errors are imported inside the methods usually via self.pyro_client? No, they are classes.
                # Since we moved 'errors' to TYPE_CHECKING, we need to import them at runtime to catch them.
                from pyrogram import errors

                chat = await self.pyro_client.join_chat(channel_identifier)
                result["status"] = "success"
                result["description"] = \
                    f"Successfully subscribed to {channel_identifier}"
                result["channel_id"] = chat.id
                result["channel_name"] = chat.title
            except errors.UserAlreadyParticipant:
                chat = await self.pyro_client.get_chat(channel_identifier)
                result["status"] = "already_subscribed"
                result["description"] = \
                    f"Already subscribed to {channel_identifier}"
                result["channel_id"] = chat.id
                result["channel_name"] = chat.title
            except errors.InviteRequestSent:
                result["status"] = "request_sent"
                result["description"] = \
                    f"Request to join {channel_identifier} sent for approval"
            except errors.PeerIdInvalid:
                result["status"] = "error"
                result["description"] = "\
                    Invalid channel ID. Make sure it's correct."
            except errors.ChannelPrivate:
                result["status"] = "private_channel"
                result["description"] = \
                    (
                        "The channel is private and cannot be "
                        "accessed directly by ID."
                )
            except Exception as e:
                result["status"] = "error"
                result["description"] = \
                    f"Error subscribing to {channel_identifier}: {str(e)}"

            return result

    async def unsubscribe_from_channel(self, channel_identifier: str):
        try:
            await self.pyro_client.leave_chat(str(channel_identifier))
            return {
                "status": "success",
                "description": f"Unsubscribed from {channel_identifier}"
            }
        except Exception:
            return {
                "status": "error",
                "description": f"Error unsubscribing from {channel_identifier}"
            }

    async def _refresh_dialogs(self):
        """
        Iterates through dialogs to refresh the internal peer cache.
        Useful when the session is fresh but we have IDs from the database.
        """
        try:
             async for dialog in self.pyro_client.get_dialogs(limit=500):
                 pass # Just iterating populates the cache
        except Exception as e:
             # Log error properly if needed, but for now silent catch or logger
             pass

    async def fetch(self, channel_identifier: str, min_id: int = 0):
        """
        Fetches the messages from the channel.
        """
        msgs = []
        try:
            from pyrogram import errors # Import errors for runtime exception handling
            
            # Helper to perform the fetch logic
            async def _do_fetch():
                m = []
                # If we have scraped this channel before, we only need messages > min_id
                # However, Pyrogram's `get_chat_history` iterates from newest to oldest.
                # So we iterate and stop when we hit min_id.
                
                async for message in self.pyro_client.get_chat_history(
                    channel_identifier,
                    limit=self.message_hist_limit # Use the limit from config
                ):
                    # Stop if we reached already indexed messages
                    if message.id <= min_id:
                        break

                    if message.caption or message.text:
                        m.append(
                            {
                                "post_id": message.id,
                                "text": message.caption or message.text,
                                "date": int(message.date.timestamp()) if message.date else 0
                            }
                        )
                        # DEBUG: Print preview
                        # print(f"🔴DEBUG: Scraped msg {message.id}: {(message.caption or message.text)[:50]}...")
                    if len(m) >= self.message_hist_limit:
                        break
                return m

            try:
                msgs = await _do_fetch()
            except (errors.PeerIdInvalid, KeyError, IndexError):
                # KeyError can happen in sqlite_storage if peer not found
                await self._refresh_dialogs()
                msgs = await _do_fetch()

            
        except errors.FloodWait as e:
            print(f"Flood wait: {e.x} seconds")
            await asyncio.sleep(e.x)
        except Exception:
            import traceback
            traceback.print_exc()

        return msgs
