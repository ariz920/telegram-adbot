import asyncio
import random
from telethon import TelegramClient, events, Button, functions, types
from telethon.sessions import StringSession
import os
import json
import time
from telethon.errors import (
    FloodWaitError, MessageNotModifiedError
)
from telethon.errors.rpcerrorlist import AuthKeyDuplicatedError, AuthKeyUnregisteredError
from telethon.tl.functions.account import UpdateProfileRequest
from telethon.tl.functions.photos import UploadProfilePhotoRequest
import socks
OWNER_ID = int(os.environ["OWNER_ID"])
API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
DATA_DIR = os.environ.get("DATA_DIR", "/data")
os.makedirs(DATA_DIR, exist_ok=True)

def data_path(filename):
    return os.path.join(DATA_DIR, filename)

accounts = {}
active_processes = {}
stop_signals = {}
group_delays = {}
process_delays = {}
track_channels = {}
platform_links = {}
current_platforms = {}
client_locks = {}
process_media_files = {}

login_states = {}
manage_states = {}
settings_states = {}
default_proxy = None
default_proxy_str = None

# Client Analytics System - tracks message stats per account
account_stats = {}  # {phone: {"today": 0, "total": 0, "last_date": "YYYY-MM-DD"}}

def load_stats():
    global account_stats
    try:
        if os.path.exists(data_path("stats.json")):
            with open(data_path("stats.json"), "r") as f:
                account_stats = json.load(f)
    except Exception:
        account_stats = {}

def save_stats():
    try:
        with open(data_path("stats.json"), "w") as f:
            json.dump(account_stats, f, indent=2)
    except Exception:
        pass

def update_stats(phone, count=1):
    """Update message count for an account. Resets 'today' if date changed."""
    today = time.strftime("%Y-%m-%d")
    if phone not in account_stats:
        account_stats[phone] = {"today": 0, "total": 0, "last_date": today}
    
    # Reset today count if it's a new day
    if account_stats[phone].get("last_date") != today:
        account_stats[phone]["today"] = 0
        account_stats[phone]["last_date"] = today
    
    account_stats[phone]["today"] += count
    account_stats[phone]["total"] += count
    save_stats()

def get_client_stats(owner_id):
    """Get combined stats for all accounts belonging to a client (owner_id)."""
    today_total = 0
    lifetime_total = 0
    account_details = []
    
    for phone, data in accounts.items():
        if data.get("owner_id") == owner_id:
            stats = account_stats.get(phone, {"today": 0, "total": 0})
            today_total += stats.get("today", 0)
            lifetime_total += stats.get("total", 0)
            is_active = active_processes.get(phone) is not None
            account_details.append({
                "phone": phone,
                "today": stats.get("today", 0),
                "total": stats.get("total", 0),
                "active": is_active
            })
    
    return {
        "today_total": today_total,
        "lifetime_total": lifetime_total,
        "accounts": account_details,
        "account_count": len(account_details)
    }

load_stats()

async def clear_all_states(user_id):
    """Clear all flow states for a user to prevent handler conflicts."""
    if user_id in login_states:
        try:
            temp = login_states[user_id].get("temp_client")
            if temp:
                await temp.disconnect()
        except Exception:
            pass
        del login_states[user_id]
    manage_states.pop(user_id, None)
    settings_states.pop(user_id, None)

async def safe_edit(event, text):
    try:
        current = getattr(getattr(event, 'message', None), 'message', None) or getattr(event, 'raw_text', None)
        if current == text:
            return
        await event.edit(text)
    except MessageNotModifiedError:
        pass
    except Exception:
        try:
            await event.respond(text)
        except Exception:
            pass

async def cancel_existing_process(phone):
    task = active_processes.get(phone)
    if task and not task.done():
        stop_signals[phone] = True
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        active_processes[phone] = None

client = TelegramClient(StringSession(), API_ID, API_HASH).start(bot_token=BOT_TOKEN)

def save_accounts():
    with open(data_path("accounts.json"), "w") as f:
        json.dump({k: {"session": v["session"], "owner_id": v["owner_id"], "expires_at": v["expires_at"], "proxy": v.get("proxy")} for k, v in accounts.items()}, f)

def load_accounts():
    if os.path.exists(data_path("accounts.json")):
        with open(data_path("accounts.json"), "r") as f:
            data = json.load(f)
            for phone, info in data.items():
                if info.get("expires_at", 0) > int(time.time()):
                    proxy = info.get("proxy")
                    accounts[phone] = {
                        "session": info["session"],
                        "owner_id": info["owner_id"],
                        "expires_at": info["expires_at"],
                        "proxy": proxy,
                        "client": TelegramClient(StringSession(info["session"]), API_ID, API_HASH, proxy=proxy) if proxy else TelegramClient(StringSession(info["session"]), API_ID, API_HASH)
                    }

load_accounts()

async def ensure_client_ready(phone):
    user_client = accounts[phone]["client"]
    if not user_client.is_connected():
        try:
            await user_client.connect()
        except Exception:
            try:
                proxy = accounts[phone].get("proxy")
                try:
                    await user_client.disconnect()
                except Exception:
                    pass
                new_client = TelegramClient(StringSession(accounts[phone]["session"]), API_ID, API_HASH, proxy=proxy) if proxy else TelegramClient(StringSession(accounts[phone]["session"]), API_ID, API_HASH)
                accounts[phone]["client"] = new_client
                await new_client.connect()
            except Exception:
                raise

async def recreate_account_client(phone):
    lock = client_locks.setdefault(phone, asyncio.Lock())
    async with lock:
        try:
            await accounts[phone]["client"].disconnect()
        except Exception:
            pass
        proxy = accounts[phone].get("proxy")
        new_client = TelegramClient(StringSession(accounts[phone]["session"]), API_ID, API_HASH, proxy=proxy) if proxy else TelegramClient(StringSession(accounts[phone]["session"]), API_ID, API_HASH)
        accounts[phone]["client"] = new_client
        await new_client.connect()
        accounts[phone]["handlers_registered"] = False
        register_account_handlers(phone)
        try:
            await accounts[phone]["client"].send_message('me', "✅ Connection restored.")
        except Exception:
            pass

def parse_telegram_message_link(link):
    try:
        if not isinstance(link, str):
            return None
        if not link.startswith("https://t.me/"):
            return None
        path = link.replace("https://t.me/", "")
        path = path.split("?")[0].strip("/")
        parts = path.split("/")
        if len(parts) < 2:
            return None
        if parts[0] == "c" and len(parts) >= 3:
            chan_id = int(parts[1])
            msg_id = int(parts[2])
            peer_id = int(f"-100{chan_id}")
            return ("peer_id", peer_id, msg_id)
        username = parts[0]
        msg_id = int(parts[1])
        return ("username", username, msg_id)
    except Exception:
        return None

def parse_simple_proxy(proxy_str):
    s = (proxy_str or "").strip()
    if not s:
        raise ValueError("Empty proxy string")
    if "@" in s:
        auth, hostport = s.split("@", 1)
        if ":" not in auth or ":" not in hostport:
            raise ValueError("Expected username:password@host:port")
        user, pwd = auth.split(":", 1)
        host, port_str = hostport.split(":", 1)
        port = int(port_str)
        return (socks.SOCKS5, host, port, True, user, pwd)
    else:
        if ":" not in s:
            raise ValueError("Expected host:port or username:password@host:port")
        host, port_str = s.split(":", 1)
        port = int(port_str)
    return (socks.SOCKS5, host, port)

def is_saved_messages_event(event):
    try:
        to_id = getattr(event.message, 'to_id', None)
        user_id = getattr(to_id, 'user_id', None)
        return bool(event.is_private and user_id == event.sender_id)
    except Exception:
        return False

def save_settings():
    try:
        with open(data_path("settings.json"), "w") as f:
            json.dump({
                "default_proxy": default_proxy_str,
                "track_channels": track_channels,
                "group_delays": group_delays,
                "process_delays": process_delays
            }, f, indent=2)
    except Exception:
        pass

def load_settings():
    global default_proxy, default_proxy_str, track_channels, group_delays, process_delays
    try:
        if os.path.exists(data_path("settings.json")):
            with open(data_path("settings.json"), "r") as f:
                data = json.load(f)
                default_proxy_str = data.get("default_proxy")
                if default_proxy_str:
                    try:
                        default_proxy = parse_simple_proxy(default_proxy_str)
                    except Exception:
                        default_proxy = None
                # Load track channels
                loaded_tracks = data.get("track_channels", {})
                track_channels.update(loaded_tracks)
                # Load group delays
                loaded_group_delays = data.get("group_delays", {})
                group_delays.update(loaded_group_delays)
                # Load process delays
                loaded_process_delays = data.get("process_delays", {})
                process_delays.update(loaded_process_delays)
    except Exception:
        default_proxy = None

load_settings()

async def forward_to_platform_topics(reply_message, phone, copy_mode=False):
    await ensure_client_ready(phone)
    current_platform = current_platforms.get(phone)
    if current_platform is None or current_platform not in platform_links.get(phone, {}):
        return (0, 0, 0)

    links = platform_links[phone][current_platform]
    sent = failed = skipped = 0
    group_delay = group_delays.get(phone, 60)

    for link in links:
        if stop_signals.get(phone) or active_processes.get(phone) is None:
            break
        try:
            parts = link.replace("https://t.me/", "").split("/")
            group_username = parts[0]
            msg_id = int(parts[1])

            sent_id = None
            if copy_mode:
                if getattr(reply_message, 'media', None):
                    path = process_media_files.get(phone)
                    if not path:
                        try:
                            path = await reply_message.download_media()
                            process_media_files[phone] = path
                        except Exception:
                            path = None
                    sent_msg = await accounts[phone]["client"].send_file(
                        group_username,
                        file=path,
                        caption=(reply_message.text or reply_message.message or ""),
                        reply_to=msg_id
                    )
                    sent_id = getattr(sent_msg, 'id', None)
                else:
                    sent_msg = await accounts[phone]["client"].send_message(
                        entity=group_username,
                        message=reply_message.text or reply_message.message,
                        reply_to=msg_id
                    )
                    sent_id = getattr(sent_msg, 'id', None)
            else:
                try:
                    res = await accounts[phone]["client"](functions.messages.ForwardMessagesRequest(
                        from_peer=getattr(reply_message, 'chat_id', None) or getattr(reply_message, 'peer_id', None),
                        id=[reply_message.id],
                        to_peer=group_username,
                        top_msg_id=msg_id
                    ))
                    for u in getattr(res, 'updates', []):
                        m = getattr(u, 'message', None)
                        if m:
                            sent_id = getattr(m, 'id', None)
                            break
                except Exception:
                    fwd = await accounts[phone]["client"].forward_messages(group_username, reply_message)
                    sent_id = getattr(fwd, 'id', None)

            track_chan = track_channels.get(phone)
            if track_chan:
                track_link = f"https://t.me/{group_username}/{sent_id}" if sent_id else None
                try:
                    if track_link:
                        await accounts[phone]["client"].send_message(track_chan, f"✅ Message sent to {current_platform} topic: [Open]({track_link})", link_preview=False, parse_mode='md')
                    else:
                        await accounts[phone]["client"].send_message(track_chan, f"✅ Message sent to {current_platform} topic", link_preview=False)
                except Exception:
                    try:
                        msg_txt = f"✅ Message sent to {current_platform} topic"
                        if track_link:
                            msg_txt += f": {track_link}"
                        await accounts[phone]["client"].send_message(OWNER_ID, msg_txt)
                    except Exception:
                        pass

            sent += 1
            update_stats(phone)
            await asyncio.sleep(random.uniform(group_delay, group_delay + 1))

        except FloodWaitError as e:
            # Smart FloodWait handling - wait and retry
            wait_time = e.seconds + 10
            track_chan = track_channels.get(phone)
            if track_chan:
                try:
                    await accounts[phone]["client"].send_message(track_chan, f"⏳ FloodWait: Waiting {wait_time}s before retry...", link_preview=False)
                except Exception:
                    pass
            await asyncio.sleep(wait_time)
            # Retry the same link (don't continue to next)
            skipped += 1
            continue
        except Exception as e:
            txt = str(e).lower()
            try:
                if "disconnected" in txt:
                    await ensure_client_ready(phone)
                    continue
            except Exception:
                pass
            failed += 1
            continue

    return (sent, failed, skipped)

async def forward_to_all_topics(reply_message, phone, copy_mode=False):
    await ensure_client_ready(phone)
    links_map = platform_links.get(phone, {})
    if not links_map or reply_message is None:
        return (0, 0, 0)
    all_links = []
    for name in links_map:
        try:
            lst = links_map.get(name) or []
            for l in lst:
                all_links.append(l)
        except Exception:
            continue
    sent = failed = skipped = 0
    group_delay = group_delays.get(phone, 60)
    for link in all_links:
        if stop_signals.get(phone) or active_processes.get(phone) is None:
            break
        try:
            parts = link.replace("https://t.me/", "").split("/")
            group_username = parts[0]
            msg_id = int(parts[1])
            sent_id = None
            if copy_mode:
                if getattr(reply_message, 'media', None):
                    path = process_media_files.get(phone)
                    if not path:
                        try:
                            path = await reply_message.download_media()
                            process_media_files[phone] = path
                        except Exception:
                            path = None
                    sent_msg = await accounts[phone]["client"].send_file(
                        group_username,
                        file=path,
                        caption=(reply_message.text or reply_message.message or ""),
                        reply_to=msg_id
                    )
                    sent_id = getattr(sent_msg, 'id', None)
                else:
                    sent_msg = await accounts[phone]["client"].send_message(
                        entity=group_username,
                        message=reply_message.text or reply_message.message,
                        reply_to=msg_id
                    )
                    sent_id = getattr(sent_msg, 'id', None)
            else:
                try:
                    res = await accounts[phone]["client"](functions.messages.ForwardMessagesRequest(
                        from_peer=getattr(reply_message, 'chat_id', None) or getattr(reply_message, 'peer_id', None),
                        id=[reply_message.id],
                        to_peer=group_username,
                        top_msg_id=msg_id
                    ))
                    for u in getattr(res, 'updates', []):
                        m = getattr(u, 'message', None)
                        if m:
                            sent_id = getattr(m, 'id', None)
                            break
                except Exception:
                    fwd = await accounts[phone]["client"].forward_messages(group_username, reply_message)
                    sent_id = getattr(fwd, 'id', None)
            track_chan = track_channels.get(phone)
            if track_chan:
                track_link = f"https://t.me/{group_username}/{sent_id}" if sent_id else None
                try:
                    if track_link:
                        await accounts[phone]["client"].send_message(track_chan, f"✅ Message sent to topic: [Open]({track_link})", link_preview=False, parse_mode='md')
                    else:
                        await accounts[phone]["client"].send_message(track_chan, f"✅ Message sent to topic", link_preview=False)
                except Exception:
                    try:
                        msg_txt = "✅ Message sent to topic"
                        if track_link:
                            msg_txt += f": {track_link}"
                        await accounts[phone]["client"].send_message(OWNER_ID, msg_txt)
                    except Exception:
                        pass
            sent += 1
            update_stats(phone)
            await asyncio.sleep(random.uniform(group_delay, group_delay + 1))
        except FloodWaitError as e:
            # Smart FloodWait handling - wait and retry
            wait_time = e.seconds + 10
            track_chan = track_channels.get(phone)
            if track_chan:
                try:
                    await accounts[phone]["client"].send_message(track_chan, f"⏳ FloodWait: Waiting {wait_time}s before retry...", link_preview=False)
                except Exception:
                    pass
            await asyncio.sleep(wait_time)
            skipped += 1
            continue
        except Exception as e:
            txt = str(e).lower()
            try:
                if "disconnected" in txt:
                    await ensure_client_ready(phone)
                    continue
            except Exception:
                pass
            failed += 1
            continue
    return (sent, failed, skipped)

async def forward_to_groups(reply_message, phone, copy_mode=False):
    await ensure_client_ready(phone)
    sent = failed = skipped = 0
    group_delay = group_delays.get(phone, 60)
    try:
        dialogs = [d async for d in accounts[phone]["client"].iter_dialogs() if d.is_group]
    except (AuthKeyDuplicatedError, AuthKeyUnregisteredError):
        try:
            await recreate_account_client(phone)
            dialogs = [d async for d in accounts[phone]["client"].iter_dialogs() if d.is_group]
        except Exception:
            dialogs = []
    except Exception:
        try:
            await accounts[phone]["client"].send_message('me', "⚠️ Error reading groups.")
        except Exception:
            pass
        return (0, 0, 0)
    
    # Build list of targets: (dialog, topic_id or None, topic_title or None)
    targets = []
    for dialog in dialogs:
        entity = dialog.entity
        # Check if this group is a forum (has topics)
        is_forum = getattr(entity, 'forum', False)
        if is_forum:
            # Fetch all topics in this forum
            try:
                result = await accounts[phone]["client"](functions.channels.GetForumTopicsRequest(
                    channel=entity,
                    offset_date=0,
                    offset_id=0,
                    offset_topic=0,
                    limit=100
                ))
                for topic in result.topics:
                    topic_id = getattr(topic, 'id', None)
                    topic_title = getattr(topic, 'title', 'Topic')
                    if topic_id:
                        targets.append((dialog, topic_id, topic_title))
            except Exception:
                # If we can't fetch topics, just send to main chat
                targets.append((dialog, None, None))
        else:
            # Regular group, no topics
            targets.append((dialog, None, None))

    for dialog, topic_id, topic_title in targets:
        if stop_signals.get(phone) or active_processes.get(phone) is None:
            return (sent, failed, skipped)
        try:
            target_id = topic_id if topic_id else dialog.id
            target_title = topic_title if topic_title else getattr(dialog.entity, "title", "Group")

            if copy_mode:
                if reply_message.media:
                    path = process_media_files.get(phone)
                    if not path:
                        try:
                            path = await reply_message.download_media()
                            process_media_files[phone] = path
                        except Exception:
                            path = None
                    if topic_id:
                        sent_msg = await accounts[phone]["client"].send_file(dialog.id, file=path, caption=(reply_message.text or reply_message.message or ""), reply_to=topic_id)
                    else:
                        sent_msg = await accounts[phone]["client"].send_file(dialog.id, file=path, caption=(reply_message.text or reply_message.message or ""))
                    sent_id = getattr(sent_msg, 'id', None)
                else:
                    if topic_id:
                        sent_msg = await accounts[phone]["client"].send_message(dialog.id, reply_message.text or reply_message.message, link_preview=False, reply_to=topic_id)
                    else:
                        sent_msg = await accounts[phone]["client"].send_message(dialog.id, reply_message.text or reply_message.message, link_preview=False)
                    sent_id = sent_msg.id
            else:
                if topic_id:
                    sent_msg = await accounts[phone]["client"].send_message(dialog.id, reply_message.text or reply_message.message, reply_to=topic_id)
                else:
                    sent_msg = await accounts[phone]["client"].forward_messages(dialog.id, reply_message)
                sent_id = getattr(sent_msg, 'id', None)
            entity = dialog.entity
            group_title = getattr(entity, "title", "Group")
            # Use topic title if sending to a topic
            if topic_title:
                display_title = f"{group_title} > {topic_title}"
            else:
                display_title = group_title
            username = getattr(entity, "username", None)
            track_chan = track_channels.get(phone)
            if track_chan:
                track_link = None
                if sent_id and username:
                    track_link = f"https://t.me/{username}/{sent_id}"
                elif sent_id and hasattr(entity, "id") and getattr(entity, "id"):
                    try:
                        cid = int(getattr(entity, "id"))
                        track_link = f"https://t.me/c/{cid}/{sent_id}"
                    except Exception:
                        track_link = None
                try:
                    if track_link:
                        await accounts[phone]["client"].send_message(track_chan, f"✅ Message sent to {display_title}: [Open]({track_link})", link_preview=False, parse_mode='md')
                    else:
                        await accounts[phone]["client"].send_message(track_chan, f"✅ Message sent to {display_title} (no link available)", link_preview=False)
                except Exception as track_err:
                    # Track channel send failed - send to owner DM with error info
                    msg_text = f"✅ Message sent to {display_title}"
                    if track_link:
                        msg_text += f": {track_link}"
                    msg_text += f"\n⚠️ Track channel send failed: {str(track_err)[:50]}"
                    try:
                        await accounts[phone]["client"].send_message(OWNER_ID, msg_text)
                    except Exception:
                        pass
            sent += 1
            update_stats(phone)
            await asyncio.sleep(random.uniform(group_delay, group_delay + 1))
        except FloodWaitError as e:
            # Smart FloodWait handling - wait and retry
            wait_time = e.seconds + 10
            track_chan = track_channels.get(phone)
            if track_chan:
                try:
                    await accounts[phone]["client"].send_message(track_chan, f"⏳ FloodWait: Waiting {wait_time}s before retry...", link_preview=False)
                except Exception:
                    pass
            await asyncio.sleep(wait_time)
            skipped += 1
            continue
        except (AuthKeyDuplicatedError, AuthKeyUnregisteredError):
            try:
                await recreate_account_client(phone)
            except Exception:
                pass
            continue
        except Exception as e:
            txt = str(e).lower()
            try:
                if "disconnected" in txt:
                    await ensure_client_ready(phone)
                    continue
            except Exception:
                pass
            failed += 1
            continue
    return (sent, failed, skipped)

async def forward_message_to_all(reply_message, command_event, phone, copy_mode=False):
    stop_signals[phone] = False
    if active_processes.get(phone):
        active_processes[phone].cancel()
        active_processes[phone] = None
        try:
            await command_event.edit("🛑 Previous AdBot stopped.\nStarting a new one...")
        except MessageNotModifiedError:
            pass
    try:
        if copy_mode and reply_message and getattr(reply_message, 'media', None):
            if not process_media_files.get(phone):
                path = await reply_message.download_media()
                process_media_files[phone] = path
    except Exception:
        pass
    task = asyncio.create_task(manage_forwarding(reply_message, command_event, phone, copy_mode))
    task.add_done_callback(lambda t: active_processes.pop(phone, None))
    active_processes[phone] = task

def cleanup_process_media(phone):
    try:
        path = process_media_files.pop(phone, None)
        if path and os.path.exists(path):
            try:
                os.remove(path)
            except Exception:
                pass
    except Exception:
        pass

async def manage_forwarding(reply_message, command_event, phone, copy_mode=False):
    try:
        process_counter = 1
        process_delay = process_delays.get(phone, 3600)
        group_delay = group_delays.get(phone, 60)
        while True:
            try:
                mode_name = current_platforms.get(phone)
                mode_text = f"Groups & {mode_name}" if mode_name else "Groups & Forums"
                await command_event.edit(
                    f"🔄 AdBot is resuming... (Process #{process_counter})\n"
                    f"⏱️ Group Delay: {group_delay}s | Batch Delay: {process_delay}s\n"
                    f"🎯 Mode: `{mode_text}`"
                )
            except MessageNotModifiedError:
                pass
            except Exception:
                try:
                    await ensure_client_ready(phone)
                except Exception:
                    pass
            sent = failed = skipped = 0
            if current_platforms.get(phone):
                ts, tf, tk = await forward_to_groups(reply_message, phone, copy_mode)
                sent += ts; failed += tf; skipped += tk
                ts, tf, tk = await forward_to_platform_topics(reply_message, phone, copy_mode)
                sent += ts; failed += tf; skipped += tk
            else:
                ts, tf, tk = await forward_to_groups(reply_message, phone, copy_mode)
                sent += ts; failed += tf; skipped += tk
                try:
                    ts, tf, tk = await forward_to_all_topics(reply_message, phone, copy_mode)
                    sent += ts; failed += tf; skipped += tk
                except Exception:
                    pass
            if not stop_signals.get(phone):
                summary = (
                    f"✅ **Process #{process_counter} Completed**\n"
                    f"📤 Sent: {sent}\n"
                    f"❌ Failed: {failed}\n"
                    f"⏳ Skipped: {skipped} (Flood Wait)\n"
                    f"🕒 Next round in {process_delay}s..."
                )
                try:
                    await accounts[phone]["client"].send_message('me', summary)
                except Exception:
                    try:
                        await command_event.reply(summary)
                    except MessageNotModifiedError:
                        pass
            process_counter += 1
            await asyncio.sleep(process_delay)
    except Exception as e:
        txt = str(e).lower()
        if "disconnected" in txt:
            try:
                await ensure_client_ready(phone)
            except Exception:
                pass
            try:
                active_processes[phone] = asyncio.create_task(manage_forwarding(reply_message, command_event, phone, copy_mode))
                return
            except Exception:
                pass
        active_processes[phone] = None
        try:
            await accounts[phone]["client"].send_message('me', f"❌ Stopped due to error: {e}")
        except Exception:
            try:
                await client.send_message(OWNER_ID, f"❌ Account `{phone}` stopped due to error: {e}")
            except Exception:
                pass

@client.on(events.NewMessage(pattern=r'^/start$'))
async def start_menu(event):
    if event.sender_id != OWNER_ID:
        return
    # Clear any stuck states
    if event.sender_id in login_states:
        try:
            temp = login_states[event.sender_id].get("temp_client")
            if temp:
                await temp.disconnect()
        except Exception:
            pass
        del login_states[event.sender_id]
    # Also clear manage and settings states
    manage_states.pop(event.sender_id, None)
    settings_states.pop(event.sender_id, None)
    
    buttons = [
        [Button.inline("📞 Add Account", b"login")],
        [Button.inline("▶️ Start All", b"start_all"), Button.inline("⏹️ Stop All", b"stop_all")],
        [Button.inline("⚙️ Settings", b"settings"), Button.inline("❓ Help", b"help")],
        [Button.inline("📋 Manage Accounts", b"manage_accounts")]
    ]
    await event.reply("👋 **Welcome to AdBot Master Panel**", buttons=buttons)

@client.on(events.NewMessage(pattern=r'^/cancel$'))
async def cancel_command(event):
    if event.sender_id != OWNER_ID:
        return
    # Clear all stuck states
    cleared = []
    if event.sender_id in login_states:
        try:
            temp = login_states[event.sender_id].get("temp_client")
            if temp:
                await temp.disconnect()
        except Exception:
            pass
        del login_states[event.sender_id]
        cleared.append("login")
    if event.sender_id in manage_states:
        del manage_states[event.sender_id]
        cleared.append("manage")
    if event.sender_id in settings_states:
        del settings_states[event.sender_id]
        cleared.append("settings")
    if cleared:
        await event.reply(f"✅ Cleared stuck states: {', '.join(cleared)}")
    else:
        await event.reply("ℹ️ No stuck states to clear.")

@client.on(events.CallbackQuery(data=b"manage_accounts"))
async def manage_accounts_callback(event):
    if event.sender_id != OWNER_ID:
        return
    # Clear all states to prevent conflicts
    if event.sender_id in login_states:
        try:
            temp = login_states[event.sender_id].get("temp_client")
            if temp:
                await temp.disconnect()
        except Exception:
            pass
        del login_states[event.sender_id]
    manage_states.pop(event.sender_id, None)
    settings_states.pop(event.sender_id, None)
    
    if not accounts:
        await event.edit("❌ No accounts logged in.", buttons=[[Button.inline("🔙 Back", b"back_main")]])
        return
    buttons = []
    for phone in accounts:
        status = "🟢" if active_processes.get(phone) else "🔴"
        buttons.append([Button.inline(f"{status} {phone}", f"acc_{phone}")])
    buttons.append([Button.inline("🔙 Back", b"back_main")])
    await event.edit("📋 **Manage Accounts**", buttons=buttons)

@client.on(events.CallbackQuery(pattern=b"acc_(.*)"))
async def account_detail_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.")
        return
    phone = event.data.decode().split("_", 1)[1]
    if phone not in accounts:
        await event.answer("❌ Account not found.", alert=True)
        return
    is_running = active_processes.get(phone) is not None
    buttons = [
        [Button.inline("🛑 Stop & Logout" if is_running else "🚪 Logout", f"logout_{phone}")],
        [Button.inline("⏹️ Stop" if is_running else "▶️ Start", f"toggle_{phone}")],
        [Button.inline("✏️ Change Name", f"name_{phone}"), Button.inline("📝 Change Bio", f"bio_{phone}")],
        [Button.inline("🖼️ Change Photo", f"pfp_{phone}"), Button.inline("👤 Change Owner ID", f"owner_{phone}")],
        [Button.inline("📢 Track Channel", f"track_{phone}"), Button.inline("🚀 Start via Link", f"startlink_{phone}")],
        [Button.inline("📨 Start Send via Link", f"startsendlink_{phone}")],
        [Button.inline("🌐 Set Proxy", f"proxy_{phone}"), Button.inline("🔙 Back", b"manage_accounts")]
    ]
    text = (
        f"📱 **Account:** `{phone}`\n"
        f"👤 Owner ID: `{accounts[phone]['owner_id']}`\n"
        f"⏳ Expires: {time.strftime('%Y-%m-%d %H:%M', time.localtime(accounts[phone]['expires_at']))}\n"
        f"🔄 Status: {'🟢 Running' if is_running else '🔴 Stopped'}"
    )
    await event.edit(text, buttons=buttons)

@client.on(events.CallbackQuery(pattern=b"name_(.*)"))
async def manage_name_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.", alert=True)
        return
    phone = event.data.decode().split("_", 1)[1]
    if phone not in accounts:
        await event.answer("❌ Account not found.", alert=True)
        return
    manage_states[event.sender_id] = {"step": "await_name", "phone": phone}
    await event.edit("✏️ Send the new name as `First [Last]`.", buttons=[[Button.inline("🔙 Back", b"manage_accounts")]])

@client.on(events.CallbackQuery(pattern=b"bio_(.*)"))
async def manage_bio_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.", alert=True)
        return
    phone = event.data.decode().split("_", 1)[1]
    if phone not in accounts:
        await event.answer("❌ Account not found.", alert=True)
        return
    manage_states[event.sender_id] = {"step": "await_bio", "phone": phone}
    await event.edit("📝 Send the new bio text.", buttons=[[Button.inline("🔙 Back", b"manage_accounts")]])

@client.on(events.CallbackQuery(pattern=b"pfp_(.*)"))
async def manage_pfp_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.", alert=True)
        return
    phone = event.data.decode().split("_", 1)[1]
    if phone not in accounts:
        await event.answer("❌ Account not found.", alert=True)
        return
    manage_states[event.sender_id] = {"step": "await_pfp", "phone": phone}
    await event.edit("🖼️ Reply with a photo to set as profile picture.", buttons=[[Button.inline("🔙 Back", b"manage_accounts")]])

@client.on(events.CallbackQuery(pattern=b"owner_(.*)"))
async def manage_owner_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.", alert=True)
        return
    phone = event.data.decode().split("_", 1)[1]
    if phone not in accounts:
        await event.answer("❌ Account not found.", alert=True)
        return
    manage_states[event.sender_id] = {"step": "await_owner", "phone": phone}
    await event.edit("👤 Send the new owner ID (numeric).", buttons=[[Button.inline("🔙 Back", b"manage_accounts")]])

@client.on(events.CallbackQuery(pattern=b"track_(.*)"))
async def manage_track_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.", alert=True)
        return
    phone = event.data.decode().split("_", 1)[1]
    if phone not in accounts:
        await event.answer("❌ Account not found.", alert=True)
        return
    manage_states[event.sender_id] = {"step": "await_track", "phone": phone}
    await event.edit("📢 Send the track channel as @username.", buttons=[[Button.inline("🔙 Back", b"manage_accounts")]])

@client.on(events.CallbackQuery(pattern=b"startlink_(.*)"))
async def manage_startlink_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.", alert=True)
        return
    phone = event.data.decode().split("_", 1)[1]
    if phone not in accounts:
        await event.answer("❌ Account not found.", alert=True)
        return
    manage_states[event.sender_id] = {"step": "await_start_link", "phone": phone}
    await event.edit("🚀 Send the message link to start forwarding.", buttons=[[Button.inline("🔙 Back", b"manage_accounts")]])

@client.on(events.CallbackQuery(pattern=b"startsendlink_(.*)"))
async def manage_startsendlink_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.", alert=True)
        return
    phone = event.data.decode().split("_", 1)[1]
    if phone not in accounts:
        await event.answer("❌ Account not found.", alert=True)
        return
    manage_states[event.sender_id] = {"step": "await_start_send_link", "phone": phone}
    await event.edit("📨 Send the message link to start copy-send.", buttons=[[Button.inline("🔙 Back", b"manage_accounts")]])

@client.on(events.CallbackQuery(pattern=b"proxy_(.*)"))
async def manage_proxy_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.", alert=True)
        return
    phone = event.data.decode().split("_", 1)[1]
    if phone not in accounts:
        await event.answer("❌ Account not found.", alert=True)
        return
    manage_states[event.sender_id] = {"step": "await_proxy", "phone": phone}
    await event.edit("🌐 Send proxy as: TYPE HOST PORT [USER] [PASS] (TYPE: SOCKS5/HTTP)", buttons=[[Button.inline("🔙 Back", b"manage_accounts")]])

@client.on(events.NewMessage)
async def manage_states_handler(event):
    if event.sender_id != OWNER_ID or event.sender_id not in manage_states:
        return
    # Ignore commands that should be handled by other handlers
    text = (event.text or "").strip()
    if text.startswith("/start") or text.startswith("/cancel"):
        return
    state = manage_states[event.sender_id]
    phone = state.get("phone")
    if not phone or phone not in accounts:
        manage_states.pop(event.sender_id, None)
        await event.reply("❌ Account not found.")
        return
    text = (event.text or "").strip()
    step = state.get("step")
    if step == "await_name":
        parts = [p for p in text.split() if p]
        if not parts:
            await event.reply("❌ Provide a name, e.g., `John Doe`.")
            return
        first_name = parts[0]
        last_name = " ".join(parts[1:]) if len(parts) > 1 else None
        try:
            await ensure_client_ready(phone)
            await accounts[phone]["client"](UpdateProfileRequest(first_name=first_name, last_name=last_name))
            if last_name:
                await event.reply(f"✅ Name updated to {first_name} {last_name}.")
            else:
                await event.reply(f"✅ Name updated to {first_name}.")
        except Exception as e:
            await event.reply(f"❌ Failed to update name: {e}")
        manage_states.pop(event.sender_id, None)
        return
    if step == "await_bio":
        try:
            await ensure_client_ready(phone)
            await accounts[phone]["client"](UpdateProfileRequest(about=text))
            await event.reply("✅ Bio updated.")
        except Exception as e:
            await event.reply(f"❌ Failed to update bio: {e}")
        manage_states.pop(event.sender_id, None)
        return
    if step == "await_pfp":
        reply = await event.get_reply_message()
        if not reply or not reply.media:
            await event.reply("❌ Reply to a photo to set as profile picture.")
            return
        try:
            path = await reply.download_media()
            uploaded = await accounts[phone]["client"].upload_file(path)
            await accounts[phone]["client"](UploadProfilePhotoRequest(file=uploaded))
            await event.reply("✅ Profile picture updated.")
        except Exception as e:
            await event.reply(f"❌ Failed to update profile picture: {e}")
        manage_states.pop(event.sender_id, None)
        return
    if step == "await_owner":
        try:
            new_owner = int(text)
        except Exception:
            await event.reply("❌ Invalid owner ID.")
            return
        accounts[phone]["owner_id"] = new_owner
        save_accounts()
        await event.reply(f"✅ Owner ID updated to {new_owner}.")
        manage_states.pop(event.sender_id, None)
        return
    if step == "await_track":
        if not text.startswith("@"):
            await event.reply("❌ Send track channel as @username.")
            return
        track_channels[phone] = text
        save_settings()
        await event.reply(f"✅ Track channel set to {text}.")
        manage_states.pop(event.sender_id, None)
        return
    if step == "await_start_link":
        parsed = parse_telegram_message_link(text)
        if not parsed:
            await event.reply("❌ Invalid message link.")
            return
        kind, target, msg_id = parsed
        try:
            msg = await accounts[phone]["client"].get_messages(target, ids=msg_id)
            if not msg:
                await event.reply("❌ Could not fetch the message.")
                manage_states.pop(event.sender_id, None)
                return
            status_msg = await accounts[phone]["client"].send_message('me', "✅ Message fetched. Starting forwarding...")
            await forward_message_to_all(msg, status_msg, phone, copy_mode=False)
            await event.reply("✅ Started forwarding.")
        except Exception as e:
            await event.reply(f"❌ Error: {e}")
        manage_states.pop(event.sender_id, None)
        return
    if step == "await_start_send_link":
        parsed = parse_telegram_message_link(text)
        if not parsed:
            await event.reply("❌ Invalid message link.")
            return
        kind, target, msg_id = parsed
        try:
            msg = await accounts[phone]["client"].get_messages(target, ids=msg_id)
            if not msg:
                await event.reply("❌ Could not fetch the message.")
                manage_states.pop(event.sender_id, None)
                return
            status_msg = await accounts[phone]["client"].send_message('me', "✅ Message fetched. Starting copy-send...")
            await forward_message_to_all(msg, status_msg, phone, copy_mode=True)
            await event.reply("✅ Started sending.")
        except Exception as e:
            await event.reply(f"❌ Error: {e}")
        manage_states.pop(event.sender_id, None)
        return
    if step == "await_proxy":
        parts = [p for p in text.split() if p]
        if len(parts) < 3:
            await event.reply("❌ Provide proxy as: TYPE HOST PORT [USER] [PASS]")
            return
        ptype, host, port = parts[0].upper(), parts[1], int(parts[2])
        user = parts[3] if len(parts) > 3 else None
        pwd = parts[4] if len(parts) > 4 else None
        proto = socks.SOCKS5 if ptype == "SOCKS5" else socks.HTTP
        proxy = (proto, host, port, True, user, pwd) if user or pwd else (proto, host, port)
        try:
            await accounts[phone]["client"].disconnect()
        except Exception:
            pass
        accounts[phone]["proxy"] = proxy
        accounts[phone]["client"] = TelegramClient(StringSession(accounts[phone]["session"]), API_ID, API_HASH, proxy=proxy)
        await accounts[phone]["client"].connect()
        save_accounts()
        await event.reply("✅ Proxy updated and client reconnected.")
        manage_states.pop(event.sender_id, None)

@client.on(events.CallbackQuery(pattern=b"logout_(.*)"))
async def logout_account_callback(event):
    if event.sender_id != OWNER_ID:
        return
    phone = event.data.decode().split("_", 1)[1]
    if phone not in accounts:
        await event.answer("❌ Account not found.", alert=True)
        return
    if active_processes.get(phone):
        stop_signals[phone] = True
        active_processes[phone].cancel()
        try:
            await active_processes[phone]
        except asyncio.CancelledError:
            pass
        active_processes[phone] = None
    cleanup_process_media(phone)
    await accounts[phone]["client"].disconnect()
    del accounts[phone]
    save_accounts()
    await event.answer(f"✅ Account {phone} logged out and removed.", alert=True)
    await manage_accounts_callback(event)

@client.on(events.CallbackQuery(pattern=b"toggle_(.*)"))
async def toggle_account_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.", alert=True)
        return
    phone = event.data.decode().split("_", 1)[1]
    if phone not in accounts:
        await event.answer("❌ Account not found.", alert=True)
        return
    if active_processes.get(phone):
        stop_signals[phone] = True
        active_processes[phone].cancel()
        try:
            await active_processes[phone]
        except asyncio.CancelledError:
            pass
        active_processes[phone] = None
        await event.answer(f"🛑 Account {phone} stopped.", alert=True)
    else:
        reply = await event.get_reply_message()
        if not reply:
            await event.answer("⚠️ Reply to a message first.", alert=True)
            return
        stop_signals[phone] = False
        try:
            status_msg = await accounts[phone]["client"].send_message('me', f"🚀 Starting forwarding for `{phone}`...")
        except Exception as e:
            await event.answer(f"❌ Cannot start `{phone}`: {e}", alert=True)
            return
        await forward_message_to_all(reply, status_msg, phone)
        try:
            await event.respond(f"✅ Started forwarding for {phone}.")
        except Exception:
            pass
        await event.answer(f"▶️ Account {phone} started.", alert=True)
    await account_detail_callback(event)

@client.on(events.CallbackQuery(data=b"login"))
async def login_callback(event):
    if event.sender_id != OWNER_ID:
        return
    # Clear other states to prevent conflicts
    manage_states.pop(event.sender_id, None)
    settings_states.pop(event.sender_id, None)
    login_states[event.sender_id] = {"step": "login_choice"}
    buttons = [[Button.inline("❌ Cancel Login", b"cancel_login")], [Button.inline("🔙 Back", b"back_main")]]
    await event.edit("📞 Choose login method:\n\n1️⃣ Send **1** to login with phone number (OTP)\n2️⃣ Send **2** to login with StringSession\n3️⃣ Send **3** to login with phone using proxy\n4️⃣ Send **4** to login with StringSession using proxy\n\nSend `cancel` at any time to abort.", buttons=buttons)

@client.on(events.CallbackQuery(data=b"start_all"))
async def start_all_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.", alert=True)
        return
    if not accounts:
        await event.answer("⚠️ No accounts logged in.", alert=True)
        return
    reply = await event.get_reply_message()
    if not reply:
        await event.answer("⚠️ Reply to a message first.", alert=True)
        return
    started = []
    for phone in accounts:
        if active_processes.get(phone):
            await event.answer(f"⚠️ Already running for {phone}.", alert=True)
            continue
        try:
            status_msg = await accounts[phone]["client"].send_message('me', f"🚀 Starting forwarding for `{phone}`...")
        except Exception as e:
            await event.answer(f"❌ Cannot start `{phone}`: {e}", alert=True)
            continue
        await forward_message_to_all(reply, status_msg, phone)
        started.append(phone)
    if started:
        try:
            await event.respond(f"✅ Started forwarding for: {', '.join(started)}")
        except Exception:
            pass
    await back_main_callback(event)

@client.on(events.CallbackQuery(data=b"stop_all"))
async def stop_all_callback(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.answer("⏳ Finish login first.", alert=True)
        return
    if not accounts:
        await event.answer("⚠️ No accounts logged in.", alert=True)
        return
    for phone in list(active_processes.keys()):
        if active_processes.get(phone):
            stop_signals[phone] = True
            active_processes[phone].cancel()
            try:
                await active_processes[phone]
            except asyncio.CancelledError:
                pass
            active_processes[phone] = None
            cleanup_process_media(phone)
    await back_main_callback(event)

@client.on(events.CallbackQuery(data=b"settings"))
async def settings_callback(event):
    if event.sender_id != OWNER_ID:
        return
    # Clear all states to prevent conflicts
    if event.sender_id in login_states:
        try:
            temp = login_states[event.sender_id].get("temp_client")
            if temp:
                await temp.disconnect()
        except Exception:
            pass
        del login_states[event.sender_id]
    manage_states.pop(event.sender_id, None)
    settings_states.pop(event.sender_id, None)
    
    buttons = [
        [Button.inline("⏱️ Group Delay", b"set_group"), Button.inline("⏳ Batch Delay", b"set_process")],
        [Button.inline("📢 Track Channel", b"set_track"), Button.inline("🌐 Default Proxy", b"set_default_proxy")],
        [Button.inline("🔙 Back", b"back_main")]
    ]
    await event.edit("⚙️ **Settings Menu**", buttons=buttons)

@client.on(events.CallbackQuery(data=b"set_default_proxy"))
async def set_default_proxy_callback(event):
    if event.sender_id != OWNER_ID:
        return
    # Clear other states to prevent conflicts
    login_states.pop(event.sender_id, None)
    manage_states.pop(event.sender_id, None)
    settings_states[event.sender_id] = {"step": "await_default_proxy"}
    await event.edit("🌐 Send default proxy as `username:password@ip:port` or `ip:port`. Send `off` to clear.", buttons=[[Button.inline("🔙 Back", b"settings")]])

@client.on(events.CallbackQuery(data=b"set_group"))
async def set_group_callback(event):
    if event.sender_id != OWNER_ID:
        return
    # Clear other states to prevent conflicts
    login_states.pop(event.sender_id, None)
    manage_states.pop(event.sender_id, None)
    settings_states[event.sender_id] = {"step": "await_group_delay"}
    await event.edit("⏱️ Send the group delay in seconds (e.g., 60):", buttons=[[Button.inline("🔙 Back", b"settings")]])

@client.on(events.CallbackQuery(data=b"set_process"))
async def set_process_callback(event):
    if event.sender_id != OWNER_ID:
        return
    # Clear other states to prevent conflicts
    login_states.pop(event.sender_id, None)
    manage_states.pop(event.sender_id, None)
    settings_states[event.sender_id] = {"step": "await_process_delay"}
    await event.edit("⏳ Send the batch delay in seconds (e.g., 3600):", buttons=[[Button.inline("🔙 Back", b"settings")]])

@client.on(events.CallbackQuery(data=b"set_track"))
async def set_track_callback(event):
    if event.sender_id != OWNER_ID:
        return
    # Clear other states to prevent conflicts
    login_states.pop(event.sender_id, None)
    manage_states.pop(event.sender_id, None)
    settings_states[event.sender_id] = {"step": "await_track_channel"}
    await event.edit("📢 Send the track channel as @username:", buttons=[[Button.inline("🔙 Back", b"settings")]])

@client.on(events.NewMessage)
async def settings_input_handler(event):
    global default_proxy, default_proxy_str
    if event.sender_id != OWNER_ID or event.sender_id not in settings_states:
        return
    # Ignore commands that should be handled by other handlers
    text = (event.text or "").strip()
    if text.startswith("/start") or text.startswith("/cancel"):
        return
    state = settings_states.pop(event.sender_id, None)
    if not state:
        return
    step = state.get("step")
    
    if step == "await_default_proxy":
        if text.lower() in {"off", "none", "clear"}:
            default_proxy = None
            default_proxy_str = None
            save_settings()
            await event.reply("✅ Default proxy cleared.")
            return
        try:
            parsed = parse_simple_proxy(text)
            default_proxy = parsed
            default_proxy_str = text
            save_settings()
            await event.reply("✅ Default proxy saved.")
        except Exception as e:
            await event.reply(f"❌ Invalid proxy format: {e}")
    
    elif step == "await_group_delay":
        try:
            delay = int(text)
            if delay < 1:
                raise ValueError("Delay must be positive")
            for phone in accounts:
                group_delays[phone] = delay
            save_settings()
            await event.reply(f"✅ Group delay set to {delay}s for all accounts.")
        except ValueError:
            await event.reply("❌ Invalid number. Send a positive integer (e.g., 60).")
    
    elif step == "await_process_delay":
        try:
            delay = int(text)
            if delay < 1:
                raise ValueError("Delay must be positive")
            for phone in accounts:
                process_delays[phone] = delay
            save_settings()
            await event.reply(f"✅ Batch delay set to {delay}s for all accounts.")
        except ValueError:
            await event.reply("❌ Invalid number. Send a positive integer (e.g., 3600).")
    
    elif step == "await_track_channel":
        if not text.startswith("@"):
            await event.reply("❌ Send track channel as @username (e.g., @mychannel).")
            return
        for phone in accounts:
            track_channels[phone] = text
        save_settings()
        await event.reply(f"✅ Track channel set to {text} for all accounts.")

@client.on(events.CallbackQuery(data=b"help"))
async def help_callback(event):
    if event.sender_id != OWNER_ID:
        return
    text = (
        "**❓ AdBot Help Menu**\n\n"
        "➤ `/start` - Open main menu\n"
        "➤ `/login` - Add new account\n"
        "➤ `/start_all` - Start all accounts\n"
        "➤ `/stop_all` - Stop all accounts\n"
        "➤ `/group <seconds>` - Set group delay\n"
        "➤ `/process <seconds>` - Set batch delay\n"
        "➤ `/track @username` - Set track channel\n"
        "➤ `/set <platform>` - Save topic links\n"
        "➤ `/platform <platform>` - Enable platform mode\n"
        "➤ `/reset` - Disable platform mode\n"
        "➤ `/faq` - Show full FAQ\n"
        "➤ `/manage` - Manage accounts (logout/stop/start)\n\n"
        "Ft~ @razaog 🥀"
    )
    buttons = [[Button.inline("🔙 Back", b"back_main")]]
    await event.edit(text, buttons=buttons)

@client.on(events.CallbackQuery(data=b"back_main"))
async def back_main_callback(event):
    if event.sender_id != OWNER_ID:
        return
    # Clear all states when going back to main menu
    if event.sender_id in login_states:
        try:
            temp = login_states[event.sender_id].get("temp_client")
            if temp:
                await temp.disconnect()
        except Exception:
            pass
        del login_states[event.sender_id]
    manage_states.pop(event.sender_id, None)
    settings_states.pop(event.sender_id, None)
    
    buttons = [
        [Button.inline("📞 Add Account", b"login")],
        [Button.inline("▶️ Start All", b"start_all"), Button.inline("⏹️ Stop All", b"stop_all")],
        [Button.inline("⚙️ Settings", b"settings"), Button.inline("❓ Help", b"help")],
        [Button.inline("📋 Manage Accounts", b"manage_accounts")]
    ]
    try:
        await event.edit("👋 **Welcome to AdBot Master Panel**", buttons=buttons)
    except MessageNotModifiedError:
        pass

@client.on(events.NewMessage(pattern=r'^/login$'))
async def login_command(event):
    if event.sender_id != OWNER_ID:
        return
    login_states[event.sender_id] = {"step": "login_choice"}
    await event.reply("📞 Choose login method:\n\n1️⃣ Send **1** to login with phone number (OTP)\n2️⃣ Send **2** to login with StringSession\n3️⃣ Send **3** to login with phone using proxy\n4️⃣ Send **4** to login with StringSession using proxy\n\nSend `cancel` at any time to abort.")

@client.on(events.CallbackQuery(data=b"cancel_login"))
async def cancel_login_callback(event):
    if event.sender_id != OWNER_ID:
        return
    state = login_states.pop(event.sender_id, None)
    try:
        temp = state and state.get("temp_client")
        if temp:
            await temp.disconnect()
    except Exception:
        pass
    await event.answer("❌ Login cancelled.", alert=True)
    await back_main_callback(event)

@client.on(events.NewMessage)
async def login_handler(event):
    if event.sender_id != OWNER_ID or event.sender_id not in login_states:
        return
    state = login_states[event.sender_id]
    step = state["step"]
    text_in = (event.text or "").strip().lower()
    
    # Let /start be handled by the start_menu handler
    if text_in == "/start":
        return
    
    if text_in in {"cancel", "/cancel", "stop", "/stop"}:
        try:
            temp = state.get("temp_client")
            if temp:
                await temp.disconnect()
        except Exception:
            pass
        del login_states[event.sender_id]
        await event.reply("❌ Login cancelled.")
        return

    if step == "login_choice":
        choice = event.text.strip()
        if choice == "1":
            state["step"] = "phone_number"
            await event.reply("📞 Send your phone number (with country code, e.g., +1234567890).")
        elif choice == "2":
            state["step"] = "bot_session"
            await event.reply("📩 Send your Telethon StringSession string.")
        elif choice == "3":
            state["step"] = "proxy_details_phone"
            await event.reply("🌐 Send proxy as: TYPE HOST PORT [USER] [PASS] (TYPE: SOCKS5/HTTP)")
        elif choice == "4":
            state["step"] = "proxy_details_session"
            await event.reply("🌐 Send proxy as: TYPE HOST PORT [USER] [PASS] (TYPE: SOCKS5/HTTP)")
        else:
            await event.reply("❌ Invalid choice. Send **1** or **2**.")

    elif step == "phone_number":
        phone = event.text.strip()
        state["phone"] = phone
        state["step"] = "waiting_code"
        temp_client = TelegramClient(StringSession(), API_ID, API_HASH, proxy=default_proxy) if default_proxy else TelegramClient(StringSession(), API_ID, API_HASH)
        await temp_client.connect()
        try:
            sent = await temp_client.send_code_request(phone)
            state["phone_code_hash"] = sent.phone_code_hash
            state["temp_client"] = temp_client
            await event.reply("📩 Telegram code sent! Send the **code** you received.")
        except Exception as e:
            await event.reply(f"❌ Failed to send code: {e}")
            del login_states[event.sender_id]

    elif step == "waiting_code":
        code = event.text.strip()
        phone = state["phone"]
        phone_code_hash = state["phone_code_hash"]
        temp_client = state["temp_client"]
        try:
            await temp_client.sign_in(phone, code, phone_code_hash=phone_code_hash)
            me = await temp_client.get_me()
            session_str = StringSession.save(temp_client.session)
            state["session"] = session_str
            state["step"] = "owner_id"
            await event.reply("👤 Send the Telegram User ID of the account owner (the user who will control this account).")
        except Exception as e:
            if "Two-step" in str(e) or "Two-factor" in str(e) or "password" in str(e).lower():
                state["step"] = "waiting_2fa"
                await event.reply("🔐 2FA enabled. Send your **password**.")
            else:
                await event.reply(f"❌ Login failed: {e}")
                del login_states[event.sender_id]

    elif step == "waiting_2fa":
        password = event.text.strip()
        phone = state["phone"]
        phone_code_hash = state["phone_code_hash"]
        temp_client = state["temp_client"]
        try:
            await temp_client.sign_in(phone, password=password, phone_code_hash=phone_code_hash)
            session_str = StringSession.save(temp_client.session)
            state["session"] = session_str
            state["step"] = "owner_id"
            await event.reply("👤 Send the Telegram User ID of the account owner (the user who will control this account).")
        except Exception as e:
            await event.reply(f"❌ 2FA login failed: {e}")
            del login_states[event.sender_id]

    elif step == "bot_session":
        session_str = event.text.strip()
        phone = state.get("phone", "unknown")
        try:
            client_user = TelegramClient(StringSession(session_str), API_ID, API_HASH, proxy=default_proxy) if default_proxy else TelegramClient(StringSession(session_str), API_ID, API_HASH)
            await client_user.connect()
            me = await client_user.get_me()
            if not me:
                raise ValueError("Invalid session")
        except:
            await event.reply("❌ Invalid session string. Try `/login` again.")
            del login_states[event.sender_id]
            return
        state["session"] = session_str
        state["step"] = "owner_id"
        await event.reply("👤 Now send the Telegram User ID of the account owner (the user who will control this account).")

    elif step == "owner_id":
        try:
            owner_id = int(event.text.strip())
        except ValueError:
            await event.reply("❌ Invalid User ID. Please send a valid numeric ID.")
            return
        state["owner_id"] = owner_id
        state["step"] = "days"
        await event.reply("📅 How many days should this account stay logged in? (Send a number, e.g., 30)")

    elif step == "days":
        try:
            days = int(event.text.strip())
            if days <= 0:
                raise ValueError
        except ValueError:
            await event.reply("❌ Invalid number of days. Please send a positive number.")
            return
        phone = state["phone"]
        session_str = state["session"]
        owner_id = state["owner_id"]
        expires_at = int(time.time()) + days * 86400
        client = TelegramClient(StringSession(session_str), API_ID, API_HASH, proxy=default_proxy) if default_proxy else TelegramClient(StringSession(session_str), API_ID, API_HASH)
        accounts[phone] = {
            "session": session_str,
            "owner_id": owner_id,
            "expires_at": expires_at,
            "client": client
        }
        save_accounts()
        await accounts[phone]["client"].connect()
        register_account_handlers(phone)
        stop_signals[phone] = False
        active_processes[phone] = asyncio.create_task(manage_forwarding(None, event, phone))
        await event.reply("✅ Session accepted and account auto-started. Now send `@username` to set track channel for this account.")
        state["step"] = "track"

    elif step == "proxy_details_phone":
        parts = [p for p in (event.text or "").strip().split() if p]
        if len(parts) < 3:
            await event.reply("❌ Provide proxy as: TYPE HOST PORT [USER] [PASS]")
            return
        ptype, host, port = parts[0].upper(), parts[1], int(parts[2])
        user = parts[3] if len(parts) > 3 else None
        pwd = parts[4] if len(parts) > 4 else None
        proto = socks.SOCKS5 if ptype == "SOCKS5" else socks.HTTP
        proxy = (proto, host, port, True, user, pwd) if user or pwd else (proto, host, port)
        state["proxy"] = proxy
        state["step"] = "phone_number_proxy"
        await event.reply("📞 Send your phone number (with country code, e.g., +1234567890).")

    elif step == "phone_number_proxy":
        phone = event.text.strip()
        state["phone"] = phone
        state["step"] = "waiting_code_proxy"
        temp_client = TelegramClient(StringSession(), API_ID, API_HASH, proxy=state.get("proxy"))
        await temp_client.connect()
        try:
            sent = await temp_client.send_code_request(phone)
            state["phone_code_hash"] = sent.phone_code_hash
            state["temp_client"] = temp_client
            await event.reply("📩 Telegram code sent! Send the **code** you received.")
        except Exception as e:
            await event.reply(f"❌ Failed to send code: {e}")
            del login_states[event.sender_id]

    elif step == "waiting_code_proxy":
        code = event.text.strip()
        phone = state["phone"]
        phone_code_hash = state["phone_code_hash"]
        temp_client = state["temp_client"]
        try:
            await temp_client.sign_in(phone, code, phone_code_hash=phone_code_hash)
            session_str = StringSession.save(temp_client.session)
            state["session"] = session_str
            state["step"] = "owner_id_proxy"
            await event.reply("👤 Send the Telegram User ID of the account owner (the user who will control this account).")
        except Exception as e:
            if "Two-step" in str(e) or "Two-factor" in str(e) or "password" in str(e).lower():
                state["step"] = "waiting_2fa_proxy"
                await event.reply("🔐 2FA enabled. Send your **password**.")
            else:
                await event.reply(f"❌ Login failed: {e}")
                del login_states[event.sender_id]

    elif step == "waiting_2fa_proxy":
        password = event.text.strip()
        phone = state["phone"]
        phone_code_hash = state["phone_code_hash"]
        temp_client = state["temp_client"]
        try:
            await temp_client.sign_in(phone, password=password, phone_code_hash=phone_code_hash)
            session_str = StringSession.save(temp_client.session)
            state["session"] = session_str
            state["step"] = "owner_id_proxy"
            await event.reply("👤 Send the Telegram User ID of the account owner (the user who will control this account).")
        except Exception as e:
            await event.reply(f"❌ 2FA login failed: {e}")
            del login_states[event.sender_id]

    elif step == "owner_id_proxy":
        try:
            owner_id = int(event.text.strip())
        except ValueError:
            await event.reply("❌ Invalid User ID. Please send a valid numeric ID.")
            return
        state["owner_id"] = owner_id
        state["step"] = "days_proxy"
        await event.reply("📅 How many days should this account stay logged in? (Send a number, e.g., 30)")

    elif step == "days_proxy":
        try:
            days = int(event.text.strip())
            if days <= 0:
                raise ValueError
        except ValueError:
            await event.reply("❌ Invalid number of days. Please send a positive number.")
            return
        phone = state["phone"]
        session_str = state["session"]
        owner_id = state["owner_id"]
        proxy = state.get("proxy")
        expires_at = int(time.time()) + days * 86400
        client = TelegramClient(StringSession(session_str), API_ID, API_HASH, proxy=proxy)
        accounts[phone] = {
            "session": session_str,
            "owner_id": owner_id,
            "expires_at": expires_at,
            "proxy": proxy,
            "client": client
        }
        save_accounts()
        await accounts[phone]["client"].connect()
        register_account_handlers(phone)
        stop_signals[phone] = False
        active_processes[phone] = asyncio.create_task(manage_forwarding(None, event, phone))
        await event.reply("✅ Session accepted and account auto-started. Now send `@username` to set track channel for this account.")
        state["step"] = "track"

    elif step == "proxy_details_session":
        parts = [p for p in (event.text or "").strip().split() if p]
        if len(parts) < 3:
            await event.reply("❌ Provide proxy as: TYPE HOST PORT [USER] [PASS]")
            return
        ptype, host, port = parts[0].upper(), parts[1], int(parts[2])
        user = parts[3] if len(parts) > 3 else None
        pwd = parts[4] if len(parts) > 4 else None
        proto = socks.SOCKS5 if ptype == "SOCKS5" else socks.HTTP
        proxy = (proto, host, port, True, user, pwd) if user or pwd else (proto, host, port)
        state["proxy"] = proxy
        state["step"] = "bot_session_proxy"
        await event.reply("📩 Send your Telethon StringSession string.")

    elif step == "bot_session_proxy":
        session_str = event.text.strip()
        phone = state.get("phone", "unknown")
        proxy = state.get("proxy")
        try:
            client_user = TelegramClient(StringSession(session_str), API_ID, API_HASH, proxy=proxy)
            await client_user.connect()
            me = await client_user.get_me()
            if not me:
                raise ValueError("Invalid session")
        except:
            await event.reply("❌ Invalid session string. Try `/login` again.")
            del login_states[event.sender_id]
            return
        state["session"] = session_str
        state["step"] = "owner_id_proxy_session"
        await event.reply("👤 Now send the Telegram User ID of the account owner (the user who will control this account).")

    elif step == "owner_id_proxy_session":
        try:
            owner_id = int(event.text.strip())
        except ValueError:
            await event.reply("❌ Invalid User ID. Please send a valid numeric ID.")
            return
        state["owner_id"] = owner_id
        state["step"] = "days_proxy_session"
        await event.reply("📅 How many days should this account stay logged in? (Send a number, e.g., 30)")

    elif step == "days_proxy_session":
        try:
            days = int(event.text.strip())
            if days <= 0:
                raise ValueError
        except ValueError:
            await event.reply("❌ Invalid number of days. Please send a positive number.")
            return
        phone = state.get("phone", "unknown")
        session_str = state["session"]
        owner_id = state["owner_id"]
        proxy = state.get("proxy")
        expires_at = int(time.time()) + days * 86400
        client = TelegramClient(StringSession(session_str), API_ID, API_HASH, proxy=proxy)
        accounts[phone] = {
            "session": session_str,
            "owner_id": owner_id,
            "expires_at": expires_at,
            "proxy": proxy,
            "client": client
        }
        # Set default values for the new account
        group_delays[phone] = 60
        process_delays[phone] = 3600
        current_platforms[phone] = None
        platform_links[phone] = {}
        # track_channels[phone] is optional - will be set if user provides it
        save_accounts()
        await accounts[phone]["client"].connect()
        register_account_handlers(phone)
        stop_signals[phone] = False
        # Don't auto-start forwarding with None message - wait for user to send a message link
        active_processes[phone] = None
        await event.reply("✅ Session accepted! Now send `@username` to set track channel for this account, or send `/cancel` to skip.")
        state["step"] = "track"

    elif step == "track":
        text = event.text.strip()
        # Skip if message is a command - let other handlers process it
        if text.startswith("/"):
            # Clear the login state and let the global handler process
            del login_states[event.sender_id]
            return
        # Skip if message looks like a link
        if text.startswith("https://") or text.startswith("http://"):
            return
        
        track = text
        if not track.startswith("@"):
            await event.reply("❌ Send track channel as @username (e.g., @mychannel). Or send /cancel to skip.")
            return
        phone = state.get("phone", "unknown")
        if phone in accounts:
            track_channels[phone] = track
            group_delays[phone] = 60
            process_delays[phone] = 3600
            current_platforms[phone] = None
            platform_links[phone] = {}
            save_settings()
            await event.reply(f"✅ Track channel set to {track}. Account {phone} ready and running!")
        else:
            await event.reply(f"⚠️ Account not found. Track channel set to {track} anyway.")
        del login_states[event.sender_id]

def register_account_handlers(phone):
    if accounts[phone].get("handlers_registered"):
        return
    user_client = accounts[phone]["client"]
    owner_id = accounts[phone]["owner_id"]

    @user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.start(?:\s+(.+))?$'))
    async def acc_start(event):
        if event.sender_id != owner_id and not is_saved_messages_event(event):
            return
        
        message_link = event.pattern_match.group(1)
        reply = await event.get_reply_message()
        
        if not reply and not message_link:
            await safe_edit(event, "⚠️ Please reply to a message or send `.start <message_link>` to start the process.")
            return

        await cancel_existing_process(phone)
        
        if message_link:
            try:
                message_link = message_link.strip()
                if not message_link.startswith("https://t.me/"):
                    await safe_edit(event, "❌ Invalid message link. Please use a valid Telegram message link.")
                    return
                
                parts = message_link.replace("https://t.me/", "").split("/")
                if len(parts) < 2:
                    await safe_edit(event, "❌ Invalid message link format.")
                    return
                
                if parts[0] == "c":
                    chat_id = int("-100" + parts[1])
                    msg_id = int(parts[2])
                else:
                    chat_id = parts[0]
                    msg_id = int(parts[1])
                
                reply = await user_client.get_messages(chat_id, ids=msg_id)
                if not reply:
                    await safe_edit(event, "❌ Could not fetch the message. Please ensure the link is correct and you have access to it.")
                    return
                
                await safe_edit(event, "✅ Message fetched successfully. Starting forwarding process...")
            except Exception as e:
                await safe_edit(event, f"❌ Error fetching message: {str(e)}")
                return
        
        await forward_message_to_all(reply, event, phone, copy_mode=False)

    @user_client.on(events.NewMessage(outgoing=True, pattern=r'^(?:\.startsend|\.forwardsend)(?:\s+(.+))?$'))
    async def acc_startsend(event):
        if event.sender_id != owner_id and not is_saved_messages_event(event):
            return
        link = event.pattern_match.group(1)
        source_message = None
        if link:
            parsed = parse_telegram_message_link(link.strip())
            if not parsed:
                await safe_edit(event, "❌ Invalid message link.")
                return
            kind, target, msg_id = parsed
            try:
                source_message = await user_client.get_messages(target, ids=msg_id)
            except Exception as e:
                await safe_edit(event, f"❌ Error fetching message: {e}")
                return
            if not source_message:
                await safe_edit(event, "❌ Could not fetch the message.")
                return
        else:
            source_message = await event.get_reply_message()
            if not source_message:
                await safe_edit(event, "⚠️ Please reply to a message or send `.startsend <message_link>` to start the process.")
                return
        await cancel_existing_process(phone)
        await forward_message_to_all(source_message, event, phone, copy_mode=True)

    @user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.stop$'))
    async def acc_stop(event):
        if event.sender_id != owner_id:
            return
        task = active_processes.get(phone)
        if task and not task.done():
            stop_signals[phone] = True
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            active_processes[phone] = None
        cleanup_process_media(phone)
        await safe_edit(event, "🛑 AdBot process stopped.\n**You can restart using the `.start` command.**")

    @user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.group (\d+)$'))
    async def acc_group_delay(event):
        if event.sender_id != owner_id:
            return
        delay = int(event.pattern_match.group(1))
        group_delays[phone] = delay
        save_settings()
        await safe_edit(event, f"✅ Group delay set to {delay}s for {phone}.")

    @user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.process (\d+)$'))
    async def acc_process_delay(event):
        if event.sender_id != owner_id:
            return
        delay = int(event.pattern_match.group(1))
        process_delays[phone] = delay
        save_settings()
        await safe_edit(event, f"✅ Batch delay set to {delay}s for {phone}.")

    @user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.track (.+)$'))
    async def acc_track(event):
        if event.sender_id != owner_id:
            return
        track = event.pattern_match.group(1).strip()
        track_channels[phone] = track
        save_settings()
        try:
            await event.edit(f"✅ Track channel set to {track} for {phone}.")
        except MessageNotModifiedError:
            try:
                await event.respond(f"✅ Track channel set to {track} for {phone}.")
            except Exception:
                pass
        except Exception:
            try:
                await event.respond(f"✅ Track channel set to {track} for {phone}.")
            except Exception:
                pass

    @user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.set (\w+)$'))
    async def acc_set_links(event):
        if event.sender_id != owner_id:
            return
        reply = await event.get_reply_message()
        if not reply or not reply.text:
            await safe_edit(event, "❌ Reply to a message containing your topic links.")
            return
        name = event.pattern_match.group(1).lower()
        links = [line.strip() for line in reply.text.splitlines()
                 if line.strip().startswith("https://t.me/") and '/' in line.strip()[13:]]
        if not links:
            await safe_edit(event, "❌ No valid t.me topic links found.")
            return
        platform_links.setdefault(phone, {})
        platform_links[phone][name] = links
        await safe_edit(event, f"✅ Saved {len(links)} topic links under platform `{name}` for {phone}.")

    @user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.platform (\w+)$'))
    async def acc_platform(event):
        if event.sender_id != owner_id:
            return
        name = event.pattern_match.group(1).lower()
        if name not in platform_links.get(phone, {}):
            await safe_edit(event, f"❌ No platform named `{name}` for {phone}. Use `.set {name}` first.")
            return
        current_platforms[phone] = name
        await safe_edit(event, f"✅ Platform mode activated: `groups & {name}` for {phone}.")

    @user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.reset$'))
    async def acc_reset(event):
        if event.sender_id != owner_id:
            return
        current_platforms[phone] = None
        await safe_edit(event, f"✅ Platform Mode deactivated for {phone}.")

    @user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.faq$'))
    async def acc_faq(event):
        if event.sender_id != owner_id:
            return
        await safe_edit(event,
            "**❓ AdBot Help**\n\n"
            "➤ `.start` or `.start <message_link>`\nStart forwarding from a replied message or a link.\n\n"
            "➤ `.forwardsend` or `.startsend <message_link>`\nCopy-send the replied message (media supported) to targets.\n\n"
            "➤ `.stop`\nStop the current forwarding process.\n\n"
            "➤ `.group <seconds>`\nSet group delay.\n\n"
            "➤ `.process <seconds>`\nSet batch delay.\n\n"
            "➤ `.set <platform_name>`\nReply with topic links and save under a platform.\n\n"
            "➤ `.platform <platform_name>`\nEnable platform mode (sends to Groups & <platform> topics).\n\n"
            "➤ `.reset`\nDisable platform mode.\n\n"
            "➤ `.track @username`\nSet the track channel.\n\n"
            "➤ `.faq`\nShow this help menu.\n\n"
            "Ft~ @razaog 🥀"
        )

    @user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.show$'))
    async def acc_show(event):
        if event.sender_id != owner_id:
            return
        if not platform_links.get(phone):
            await safe_edit(event, "❌ No platforms saved yet for this account.")
            return
        message = "⬇️ **Saved Platforms:**\n\n"
        for name in platform_links[phone]:
            message += f"‼️ `{name}`\n"
        await safe_edit(event, message)

    accounts[phone]["handlers_registered"] = True

for phone in accounts:
    register_account_handlers(phone)

@client.on(events.NewMessage(pattern=r'^/start_all$'))
async def start_command(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.reply("⏳ Finish login first.")
        return
    if not accounts:
        await event.reply("⚠️ No accounts logged in. Use `/login` first.")
        return
    reply = await event.get_reply_message()
    if not reply:
        await event.reply("⚠️ Reply to a message to start forwarding.")
        return
    for phone in accounts:
        if active_processes.get(phone):
            await event.reply(f"⚠️ A forwarding process is already running for {phone}. Use `/stop` to stop it.")
            continue
        try:
            status_msg = await accounts[phone]["client"].send_message('me', f"🚀 Starting forwarding for `{phone}`...")
        except Exception:
            status_msg = await event.respond(f"🚀 Starting forwarding for `{phone}`...")
        await forward_message_to_all(reply, status_msg, phone)

@client.on(events.NewMessage(pattern=r'^/stop_all$'))
async def stop_command(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.reply("⏳ Finish login first.")
        return
    if not accounts:
        await event.reply("⚠️ No accounts logged in.")
        return
    for phone in list(active_processes.keys()):
        if active_processes.get(phone):
            stop_signals[phone] = True
            active_processes[phone].cancel()
            try:
                await active_processes[phone]
            except asyncio.CancelledError:
                pass
            active_processes[phone] = None
            cleanup_process_media(phone)
    await event.reply("🛑 All AdBot processes stopped.\n**You can restart using `/start` command.**")

@client.on(events.NewMessage(pattern=r'^/track (.+)$'))
async def set_track_channel(event):
    if event.sender_id != OWNER_ID:
        return
    # If user is in login flow (especially track step), let the login handler deal with it
    if event.sender_id in login_states:
        if login_states[event.sender_id].get("step") == "track":
            return  # Silently skip - login handler will process this
        await event.reply("⏳ Finish login first.")
        return
    track = event.pattern_match.group(1).strip()
    if not accounts:
        await event.reply("⚠️ No accounts logged in.")
        return
    for phone in accounts:
        track_channels[phone] = track
    save_settings()
    await event.reply(f"✅ Track channel set to {track} for all accounts.")

@client.on(events.NewMessage(pattern=r'^/report (\d+)$'))
async def send_client_report(event):
    """Send analytics report to a client by their user ID."""
    if event.sender_id != OWNER_ID:
        return
    client_id = int(event.pattern_match.group(1))
    stats = get_client_stats(client_id)
    
    if stats["account_count"] == 0:
        await event.reply(f"❌ No accounts found for client ID: {client_id}")
        return
    
    # Generate positive report message
    today = time.strftime("%B %d, %Y")
    active_count = sum(1 for acc in stats["accounts"] if acc["active"])
    
    report = (
        f"📊 **Your AdBot Performance Report**\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📅 Date: {today}\n\n"
        f"🚀 **Today's Performance**\n"
        f"✅ Messages Delivered: **{stats['today_total']:,}**\n\n"
        f"📈 **Lifetime Stats**\n"
        f"✅ Total Messages Sent: **{stats['lifetime_total']:,}**\n\n"
        f"📱 **Accounts Overview**\n"
        f"🟢 Active: {active_count}/{stats['account_count']}\n\n"
    )
    
    # Add per-account breakdown (positive only)
    for acc in stats["accounts"]:
        status = "🟢" if acc["active"] else "🔴"
        phone_masked = acc["phone"][:6] + "..." + acc["phone"][-2:] if len(acc["phone"]) > 8 else acc["phone"]
        report += f"{status} `{phone_masked}`: {acc['today']:,} today | {acc['total']:,} total\n"
    
    report += (
        f"\n━━━━━━━━━━━━━━━━━━━━━━\n"
        f"💪 Your ads are reaching thousands!\n"
        f"🔥 Keep the momentum going!"
    )
    
    # Send to client's DM using one of their accounts
    sent = False
    for phone, data in accounts.items():
        if data.get("owner_id") == client_id:
            try:
                await accounts[phone]["client"].send_message(client_id, report)
                sent = True
                await event.reply(f"✅ Report sent to client {client_id}")
                break
            except Exception as e:
                continue
    
    if not sent:
        # Fallback - send via bot
        try:
            await client.send_message(client_id, report)
            await event.reply(f"✅ Report sent to client {client_id} (via bot)")
        except Exception as e:
            await event.reply(f"❌ Failed to send report: {e}")

@client.on(events.NewMessage(pattern=r'^/clients$'))
async def list_clients(event):
    """List all unique clients with their account counts."""
    if event.sender_id != OWNER_ID:
        return
    
    client_data = {}
    for phone, data in accounts.items():
        owner_id = data.get("owner_id", "Unknown")
        if owner_id not in client_data:
            client_data[owner_id] = {"count": 0, "active": 0, "phones": []}
        client_data[owner_id]["count"] += 1
        client_data[owner_id]["phones"].append(phone)
        # Check if account is actively running
        if active_processes.get(phone) is not None:
            client_data[owner_id]["active"] += 1
    
    if not client_data:
        await event.reply("❌ No accounts found.")
        return
    
    msg = "👥 **Clients Overview**\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
    for owner_id, info in client_data.items():
        stats = get_client_stats(owner_id)
        msg += f"👤 **Client ID:** `{owner_id}`\n"
        msg += f"📱 Accounts: {info['count']} | 🟢 Running: {info['active']}/{info['count']}\n"
        msg += f"✅ Today: {stats['today_total']:,} | Total: {stats['lifetime_total']:,}\n\n"
    
    msg += "━━━━━━━━━━━━━━━━━━━━━━\n"
    msg += "💡 Use `/report [client_id]` to send report"
    await event.reply(msg)

@client.on(events.NewMessage(pattern=r'^/group (\d+)$'))
async def set_group_delay(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.reply("⏳ Finish login first.")
        return
    delay = int(event.pattern_match.group(1))
    if not accounts:
        await event.reply("⚠️ No accounts logged in.")
        return
    for phone in accounts:
        group_delays[phone] = delay
    save_settings()
    await event.reply(f"✅ Group delay set to {delay}s for all accounts.")

@client.on(events.NewMessage(pattern=r'^/process (\d+)$'))
async def set_process_delay(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.reply("⏳ Finish login first.")
        return
    delay = int(event.pattern_match.group(1))
    if not accounts:
        await event.reply("⚠️ No accounts logged in.")
        return
    for phone in accounts:
        process_delays[phone] = delay
    save_settings()
    await event.reply(f"✅ Batch delay set to {delay}s for all accounts.")

@client.on(events.NewMessage(pattern=r'^/reset$'))
async def cmd_reset(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.reply("⏳ Finish login first.")
        return
    if not accounts:
        await event.reply("⚠️ No accounts logged in.")
        return
    for phone in accounts:
        current_platforms[phone] = None
    await event.reply("✅ Platform Mode deactivated for all accounts.")

@client.on(events.NewMessage(pattern=r'^/set (\w+)$'))
async def cmd_set_links(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.reply("⏳ Finish login first.")
        return
    reply = await event.get_reply_message()
    if not reply or not reply.text:
        await event.reply("❌ Reply to a message containing your topic links.")
        return
    name = event.pattern_match.group(1).lower()
    links = [line.strip() for line in reply.text.splitlines()
             if line.strip().startswith("https://t.me/") and '/' in line.strip()[13:]]
    if not links:
        await event.reply("❌ No valid t.me topic links found.")
        return
    if not accounts:
        await event.reply("⚠️ No accounts logged in.")
        return
    for phone in accounts:
        platform_links.setdefault(phone, {})
        platform_links[phone][name] = links
    await event.reply(f"✅ Saved {len(links)} topic links under platform `{name}` for all accounts.")

@client.on(events.NewMessage(pattern=r'^/platform (\w+)$'))
async def cmd_activate_platform(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.reply("⏳ Finish login first.")
        return
    name = event.pattern_match.group(1).lower()
    if not accounts:
        await event.reply("⚠️ No accounts logged in.")
        return
    for phone in accounts:
        if name not in platform_links.get(phone, {}):
            await event.reply(f"❌ No platform named `{name}` for {phone}. Use `/set {name}` first.")
            return
        current_platforms[phone] = name
    await event.reply(f"✅ Platform mode activated: `groups & {name}` for all accounts.")

@client.on(events.NewMessage(pattern=r'^/faq$'))
async def help_command(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.reply("⏳ Finish login first.")
        return
    await event.reply(
        "**❓ AdBot Help**\n\n"
        "➤ `/login`\nAdd a new account.\n\n"
        "➤ `/start_all`\nStart forwarding for all accounts.\n\n"
        "➤ `/stop_all`\nStop all forwarding processes.\n\n"
        "➤ `/group <seconds>`\nSet group delay for all accounts.\n\n"
        "➤ `/process <seconds>`\nSet batch delay for all accounts.\n\n"
        "➤ `/set <platform_name>`\nReply with topic links and save under a platform.\n\n"
        "➤ `/platform <platform_name>`\nEnable platform mode (sends to Groups & <platform> topics).\n\n"
        "➤ `/reset`\nDisable platform mode for all accounts.\n\n"
        "➤ `/track @username`\nSet the track channel for all accounts.\n\n"
        "➤ `/faq`\nShow this help menu.\n"
        "➤ `/manage`\nOpen account manager.\n\n"
    )

@client.on(events.NewMessage(pattern=r'^/show$'))
async def show_saved_platforms(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.reply("⏳ Finish login first.")
        return
    if not accounts:
        await event.reply("❌ No accounts logged in.")
        return
    phone = list(accounts.keys())[0]
    if not platform_links.get(phone):
        await event.reply("❌ No platforms saved yet.")
        return
    message = "⬇️ **Saved Platforms:**\n\n"
    for name in platform_links[phone]:
        message += f"‼️ `{name}`\n"
    await event.reply(message)

@client.on(events.NewMessage(pattern=r'^/manage$'))
async def manage_command(event):
    if event.sender_id != OWNER_ID:
        return
    if event.sender_id in login_states:
        await event.reply("⏳ Finish login first.")
        return
    # Handle /manage command separately - send reply instead of edit
    if not accounts:
        await event.reply("❌ No accounts logged in.", buttons=[[Button.inline("🔙 Back", b"back_main")]])
        return
    buttons = []
    for phone in accounts:
        status = "🟢" if active_processes.get(phone) else "🔴"
        buttons.append([Button.inline(f"{status} {phone}", f"acc_{phone}")])
    buttons.append([Button.inline("🔙 Back", b"back_main")])
    await event.reply("📋 **Manage Accounts**", buttons=buttons)

async def expiry_checker():
    while True:
        now = int(time.time())
        expired = [p for p, info in accounts.items() if info["expires_at"] <= now]
        for phone in expired:
            if active_processes.get(phone):
                stop_signals[phone] = True
                active_processes[phone].cancel()
                try:
                    await active_processes[phone]
                except asyncio.CancelledError:
                    pass
                active_processes[phone] = None
            await accounts[phone]["client"].disconnect()
            del accounts[phone]
            save_accounts()
            try:
                await client.send_message(
                    OWNER_ID,
                    f"⚠️ Account `{phone}` has **expired** and was automatically logged out."
                )
            except:
                pass
        await asyncio.sleep(60)

async def daily_expiry_checker():
    while True:
        await asyncio.sleep(86400)
        now = int(time.time())
        soon = [p for p, info in accounts.items() if 0 < info["expires_at"] - now <= 86400]
        for phone in soon:
            try:
                await client.send_message(
                    OWNER_ID,
                    f"⚠️ Account `{phone}` will **expire within 24 hours**."
                )
            except:
                pass

async def auto_restart_accounts():
    for phone in list(accounts.keys()):
        info = accounts[phone]
        if info["expires_at"] <= int(time.time()):
            del accounts[phone]
            continue
        try:
            await info["client"].connect()
            accounts[phone]["handlers_registered"] = False
            register_account_handlers(phone)
            stop_signals[phone] = False
            try:
                status_msg = await info["client"].send_message('me', "✅ Auto-restart: starting forwarding...")
                active_processes[phone] = asyncio.create_task(manage_forwarding(None, status_msg, phone))
            except asyncio.CancelledError:
                # Task was cancelled during startup, skip this account
                pass
        except asyncio.CancelledError:
            # Handle cancellation gracefully
            pass
        except Exception as e:
            try:
                await info["client"].disconnect()
            except:
                pass
            del accounts[phone]
            try:
                await client.send_message(
                    OWNER_ID,
                    f"❌ Failed to auto-restart account `{phone}`: {e}"
                )
            except:
                pass
    save_accounts()

async def handlers_health_monitor():
    while True:
        try:
            for phone, info in list(accounts.items()):
                try:
                    if not info["client"].is_connected():
                        await ensure_client_ready(phone)
                    if not info.get("handlers_registered"):
                        register_account_handlers(phone)
                except Exception:
                    pass
        except Exception:
            pass
        await asyncio.sleep(300)

async def main():
    print("✅ Master AdBot (Bot login) is live...")
    asyncio.create_task(expiry_checker())
    asyncio.create_task(daily_expiry_checker())
    asyncio.create_task(handlers_health_monitor())
    await auto_restart_accounts()
    await client.run_until_disconnected()

if __name__ == "__main__":
    client.loop.run_until_complete(main())
