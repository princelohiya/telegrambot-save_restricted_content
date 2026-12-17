"""
downloader.py — Media acquisition via the *user* client.

Responsibilities:
    • Fetch the original message through the user account (MTProto), which
      can read restricted ("protect content") chats and private channels
      the user account has joined — places a bot token cannot reach.
    • Download media to TEMP_DOWNLOAD_DIR with progress reporting and a
      stall watchdog that actively cancels frozen transfers.
    • Extract the metadata (caption, mime type, duration, thumbnail, file
      name) the sender module needs to reproduce the post faithfully.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import time
import uuid
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from pyrogram import Client
from pyrogram.errors import (
    BotMethodInvalid,
    ChannelPrivate,
    ChatAdminRequired,
    FloodWait,
    MessageIdsEmpty,
    UserNotParticipant,
)
from pyrogram.file_id import FileId

from config import (
    DOWNLOAD_PART_BATCH,
    DOWNLOAD_TIMEOUT,
    DOWNLOAD_WORKERS,
    MAX_FILE_SIZE,
    TEMP_DOWNLOAD_DIR,
)

log = logging.getLogger(__name__)

# Cache of scanned forum-topic reply lists, keyed by (chat_id, topic_id).
# Avoids re-walking a whole topic for every message in a batch.
_TOPIC_MESSAGE_CACHE: dict = {}

# Type alias for the async progress callback: (current, total) -> None
ProgressCallback = Callable[[int, int], Awaitable[None]]

# How often (seconds) the stall watchdog checks liveness.
_WATCHDOG_INTERVAL = 10.0


@dataclass
class MediaInfo:
    """Everything the sender needs to re-upload a piece of media."""

    path: str                       # local file path after download
    kind: str                       # photo | video | document | audio | voice | video_note | animation | sticker
    mime_type: str | None = None
    caption: str | None = None
    file_name: str | None = None
    duration: int | None = None     # seconds (audio/video)
    width: int | None = None
    height: int | None = None
    thumb_path: str | None = None   # downloaded thumbnail (may be None)


def get_media(message: Any) -> Any:
    """
    Return the media object attached to a message, or None for pure text.

    Works across photo, video, document, audio, voice, video_note,
    animation and sticker message types.
    """
    for attr in (
        "photo", "video", "document", "audio",
        "voice", "video_note", "animation", "sticker",
    ):
        obj = getattr(message, attr, None)
        if obj is not None:
            return obj
    return None


async def _try_get_messages(user: Client, chat_id, message_id):
    """Return a non-empty Message or None; never raises except FloodWait."""
    try:
        messages = await user.get_messages(chat_id, message_id)
        if isinstance(messages, list):
            message = messages[0] if messages else None
        else:
            message = messages
        if message is not None and not getattr(message, "empty", False):
            return message
        return None
    except FloodWait as e:
        log.warning("FloodWait %ss while fetching %s#%s", e.value, chat_id, message_id)
        await asyncio.sleep(e.value + 1)
        return await _try_get_messages(user, chat_id, message_id)
    except (ChannelPrivate, ChatAdminRequired, UserNotParticipant) as e:
        # Access errors must propagate so the caller can report them instead
        # of silently treating the message as "deleted".
        raise
    except Exception as e:  # noqa: BLE001
        log.warning("get_messages(%s, %s) raised %s: %s", chat_id, message_id, type(e).__name__, e)
        return None


async def _scan_topic_replies(user: Client, chat_id, topic_id, target_id):
    """Scan a forum topic's replies for target_id; cache non-empty results."""
    cache_key = (str(chat_id), topic_id)
    cached = _TOPIC_MESSAGE_CACHE.get(cache_key)
    if cached is None:
        found_list: list = []
        try:
            async for m in user.get_discussion_replies(chat_id, topic_id):
                found_list.append(m)
                if len(found_list) >= 5000:
                    break
        except BotMethodInvalid:
            # Expected when the session is a bot account; skip quietly.
            log.debug("Topic scan unavailable (bot session) for %s (topic %s).", chat_id, topic_id)
            found_list = []
            cached = None
        except Exception as e:  # noqa: BLE001
            log.warning("Topic scan failed for %s (topic %s): %s: %s", chat_id, topic_id, type(e).__name__, e)
            # Do not cache failures so we can retry later.
            found_list = []
            cached = None
        else:
            _TOPIC_MESSAGE_CACHE[cache_key] = found_list
            cached = found_list
    for m in (cached or []):
        if getattr(m, "id", None) == target_id and not getattr(m, "empty", False):
            return m
    return None


async def _scan_history(user: Client, chat_id, target_id, limit=3000):
    """Scan recent chat history (newest first) for a message with target_id."""
    try:
        count = 0
        async for m in user.get_chat_history(chat_id, limit=limit):
            count += 1
            if getattr(m, "id", None) == target_id and not getattr(m, "empty", False):
                return m
            # stop early once we've passed well below the target id
            if getattr(m, "id", None) is not None and m.id < target_id - 500:
                break
        log.info("History scan %s: checked %d messages, target %s not found", chat_id, count, target_id)
    except BotMethodInvalid:
        log.debug("History scan unavailable (bot session) for %s.", chat_id)
    except Exception as e:  # noqa: BLE001
        log.warning("History scan failed for %s: %s: %s", chat_id, type(e).__name__, e)
    return None


async def fetch_message(
    user: Client,
    chat_id: str | int,
    message_id: int,
    topic_id: int | None = None,
):
    """
    Fetch one message with the user client, honouring FloodWait (one retry).

    Errors such as ChannelPrivate / ChatAdminRequired are intentionally NOT
    swallowed: the caller turns them into user-friendly feedback.

    Strategy (in order):
      1. Direct get_messages by id.
      2. If a topic id is given, scan that topic's replies (cached).
      3. Also scan the topic whose root is the message id itself (covers the
         case where the two numbers in the link are interpreted the other way).
      4. Join the chat (public chats) and retry the direct fetch.
      5. Scan recent chat history for the target id.
    """
    log.info("fetch_message: chat=%s id=%s topic=%s", chat_id, message_id, topic_id)

    # ---- join first (public chats) so subsequent fetches work ------------ #
    if isinstance(chat_id, str):
        try:
            await user.join_chat(chat_id)
            log.debug("join_chat ok (or already member): %s", chat_id)
        except BotMethodInvalid:
            log.debug("join_chat unavailable (bot session) for %s; continuing.", chat_id)
        except Exception as e:  # noqa: BLE001
            log.debug("join_chat %s: %s: %s", chat_id, type(e).__name__, e)

    # ---- 1. direct fetch ------------------------------------------------ #
    msg = await _try_get_messages(user, chat_id, message_id)
    if msg is not None:
        return msg

    # ---- access check: distinguish "no access" from "deleted" ----------- #
    try:
        await user.get_chat_member(chat_id, "me")
    except UserNotParticipant:
        log.warning("Account is not a member of %s; cannot fetch #%s.", chat_id, message_id)
        raise
    except Exception as e:  # noqa: BLE001
        log.debug("get_chat_member %s: %s: %s", chat_id, type(e).__name__, e)

    # ---- 2/3. forum-topic reply scans ---------------------------------- #
    candidate_topics = []
    if topic_id is not None and topic_id != message_id:
        candidate_topics.append(topic_id)
    # Try the message id itself as a topic root (swapped interpretation).
    candidate_topics.append(message_id)
    for t in candidate_topics:
        found = await _scan_topic_replies(user, chat_id, t, message_id)
        if found is not None:
            return found

    # ---- 4. retry direct fetch after join (already joined above) -------- #
    msg = await _try_get_messages(user, chat_id, message_id)
    if msg is not None:
        return msg

    # ---- 5. recent history scan ---------------------------------------- #
    msg = await _scan_history(user, chat_id, message_id)
    if msg is not None:
        return msg

    raise MessageIdsEmpty


async def download_media(
    user: Client,
    message: Any,
    progress: ProgressCallback | None = None,
) -> MediaInfo:
    """
    Download `message`'s media with the user client and describe it.

    Robustness:
        • FloodWait → sleep the required time, retry once.
        • Stall watchdog → if no bytes arrive for DOWNLOAD_TIMEOUT seconds,
          the download task is cancelled and TimeoutError is raised.
    """
    media = get_media(message)
    if media is None:
        raise ValueError("Message has no downloadable media.")

    # ---- refuse absurdly large files before wasting disk space ---------- #
    file_size = getattr(media, "file_size", None)
    if file_size and file_size > MAX_FILE_SIZE:
        raise ValueError(f"File too large: {file_size / 1024**3:.2f} GiB limit reached.")

    # Unique staging file name inside the temp dir.
    # A uuid token guarantees two concurrent extractions (even of the exact
    # same file) never collide on disk — pyrofork stages as "<name>.temp" and
    # os.rename() refuses to overwrite on Windows, which would fail the job.
    base_name = (
        getattr(media, "file_name", None)
        or f"tg_{message.id}_{getattr(media, 'file_unique_id', 'media')}"
    )
    safe_name = os.path.basename(str(base_name)).replace(os.sep, "_") or "media.bin"
    stem, ext = os.path.splitext(safe_name)
    target_path = os.path.join(TEMP_DOWNLOAD_DIR, f"{stem}.{uuid.uuid4().hex[:8]}{ext}")

    # ---- progress tracking / liveness state ----------------------------- #
    state = {"tick": time.monotonic()}

    async def _track(current: int, total: int) -> None:
        """Pyrogram progress hook — record liveness and forward to caller."""
        state["tick"] = time.monotonic()
        if progress:
            await progress(current, total)

    async def _watchdog(task: asyncio.Task) -> None:
        """Cancel `task` if no progress happened for DOWNLOAD_TIMEOUT s."""
        while True:
            await asyncio.sleep(_WATCHDOG_INTERVAL)
            if time.monotonic() - state["tick"] > DOWNLOAD_TIMEOUT:
                log.warning("Download stalled >%ss — cancelling.", DOWNLOAD_TIMEOUT)
                task.cancel()
                return

    async def _supervise(factory: Callable[[], Any]) -> str:
        """Run a download coroutine under watchdog supervision."""
        task = asyncio.create_task(factory())
        watchdog = asyncio.create_task(_watchdog(task))
        try:
            return await task
        except asyncio.CancelledError:
            # Distinguish "watchdog killed it" from "we were cancelled".
            if time.monotonic() - state["tick"] > DOWNLOAD_TIMEOUT:
                raise TimeoutError(
                    f"Download stalled for more than {DOWNLOAD_TIMEOUT}s."
                ) from None
            raise
        finally:
            watchdog.cancel()
            try:
                await watchdog
            except asyncio.CancelledError:
                pass

    async def _fast_download() -> str:
        """Parallel-segment download via multiple media connections."""
        return await _parallel_download(
            user, media, target_path, file_size or 0, _track
        )

    async def _stock_download() -> str:
        """Pyrogram's built-in (single-connection) downloader."""
        return await user.download_media(
            message,
            file_name=target_path,
            progress=_track,
        )

    async def _fallback() -> str:
        """Clean up any partial fast-path output, then run the stock path."""
        try:
            os.remove(target_path)
        except OSError:
            pass
        return await _stock_download()

    # ---- fast path first, stock downloader as safety net ----------------- #
    try:
        path = await _supervise(_fast_download)
    except asyncio.CancelledError:
        raise
    except Exception as e:  # noqa: BLE001 — any fast-path failure is recoverable
        log.warning(
            "Parallel download failed (%s: %s) — falling back to stock downloader.",
            type(e).__name__, e,
        )
        try:
            path = await _supervise(_fallback)
        except FloodWait as e:
            log.warning("FloodWait %ss during download; retrying once.", e.value)
            await asyncio.sleep(e.value + 1)
            path = await _supervise(_fallback)

    if not path or not os.path.exists(path):
        raise RuntimeError("Download finished but the file is missing on disk.")

    return _describe(message, media, path)


async def _parallel_download(
    user: Client,
    media: Any,
    target_path: str,
    file_size: int,
    track: ProgressCallback,
) -> str:
    """
    Download a file using several concurrent media connections.

    The stock downloader pulls 1 MiB chunks strictly sequentially over a
    single session. This splits the file into DOWNLOAD_PART_BATCH-chunk
    segments and fetches DOWNLOAD_WORKERS segments simultaneously through
    `Client.get_file` (which internally handles auth export, media sessions
    and CDN redirects). Segments are written at their byte offsets, so
    out-of-order completion is fine.

    Raises on any problem — the caller falls back to the stock downloader.
    """
    if not file_size or file_size <= 0:
        raise RuntimeError("Unknown file size — parallel download unavailable.")

    chunk_size = 1024 * 1024
    total_parts = max(1, math.ceil(file_size / chunk_size))
    workers = max(1, min(DOWNLOAD_WORKERS, total_parts))
    batch = max(1, DOWNLOAD_PART_BATCH)

    file_id = FileId.decode(media.file_id)

    # Preallocate the final size so every worker can seek-and-write its slice.
    with open(target_path, "wb") as f:
        f.truncate(file_size)

    segments: asyncio.Queue[tuple[int, int]] = asyncio.Queue()
    for start in range(0, total_parts, batch):
        segments.put_nowait((start, min(batch, total_parts - start)))

    done = 0

    async def worker() -> None:
        nonlocal done
        f = open(target_path, "r+b")
        try:
            while True:
                try:
                    start, count = segments.get_nowait()
                except asyncio.QueueEmpty:
                    return

                buf = bytearray()
                async for chunk in user.get_file(file_id, file_size, count, start):
                    buf += chunk
                    done += len(chunk)
                    await track(min(done, file_size), file_size)

                # A short mid-file segment means Telegram returned less data
                # than requested — writing it would silently corrupt the
                # sparse file. Bail out and let the caller fall back.
                last_part = start + count
                expected = count * chunk_size
                if len(buf) != expected and last_part * chunk_size <= file_size:
                    raise RuntimeError(
                        f"Short segment {start}: got {len(buf)} of {expected} bytes."
                    )

                if not buf:
                    raise RuntimeError(f"Empty segment {start} from Telegram.")

                f.seek(start * chunk_size)
                f.write(buf)
                segments.task_done()
        finally:
            f.close()

    await asyncio.gather(*(worker() for _ in range(workers)))

    if os.path.getsize(target_path) != file_size:
        raise RuntimeError("Size mismatch after parallel download.")
    return target_path


async def download_thumb(user: Client, message: Any) -> str | None:
    """Download the media thumbnail for use during re-upload (best effort)."""
    try:
        return await user.download_media(
            message,
            file_name=os.path.join(
                TEMP_DOWNLOAD_DIR, f"thumb_{getattr(message, 'id', 'x')}"
            ),
            thumb=True,
        )
    except Exception:  # noqa: BLE001 — thumbnails are strictly optional
        return None


def _describe(message: Any, media: Any, path: str) -> MediaInfo:
    """Build a MediaInfo record from the original message + media object."""
    caption = getattr(message, "caption", None) or getattr(message, "text", None)
    return MediaInfo(
        path=path,
        kind=_classify(media),
        mime_type=getattr(media, "mime_type", None),
        caption=caption or None,
        file_name=getattr(media, "file_name", None),
        duration=getattr(media, "duration", None),
        width=getattr(media, "width", None),
        height=getattr(media, "height", None),
    )


def _classify(media: Any) -> str:
    """Map a Pyrogram media object onto our internal 'kind' string."""
    name = type(media).__name__.lower()
    if "photo" in name:
        return "photo"
    if "videonote" in name:
        return "video_note"
    if "video" in name:
        return "video"
    if "voice" in name:
        return "voice"
    if "audio" in name:
        return "audio"
    if "animation" in name:
        return "animation"
    if "sticker" in name:
        return "sticker"
    return "document"
