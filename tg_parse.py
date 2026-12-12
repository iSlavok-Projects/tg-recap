#!/usr/bin/env python3
"""
tg_parse.py: выгружает максимум своих данных из Telegram в SQLite (tg.db) для итогов.
Медиафайлы не качает, только метаданные. Каждое сообщение хранится целиком в raw
(сжатый JSON), так что любое поле можно достать потом без перекачки.

Запуск (рядом с tg_wrapped.session, логиниться заново не надо):
  pip install telethon
  python tg_parse.py
Прервался или упал — та же команда продолжит с места остановки.

Фазы (по порядку, от дешёвого и важного к долгому):
  account   профиль, контакты, дни рождения, сеансы, папки, стикеры, гифки, звёзды, подарки, сторис
  dialogs   список всех чатов (включая архив)
  info      по группам и каналам: дата твоего вступления, роль, обсуждение канала, описание
  private   личка, боты, «Избранное» — целиком (звонки приходят тут же как служебные сообщения)
  mine      все твои сообщения во всех группах за всё время + твои комментарии в обсуждениях каналов
  users     полные профили собеседников из лички: био, число общих чатов, день рождения
  recent    вся переписка групп и посты каналов за последние --recent-days дней
  deep      группы — глубже, до даты твоего вступления; каналы — до --channel-years лет назад
  threads   ветки комментариев, где ты писал (до --thread-cap сообщений на ветку)
  reactions полные списки, кто ставил реакции на твои сообщения
  resolve   имена пользователей, которые встретились, но ещё не сохранены

Флаги:
  --only private,mine   запустить только эти фазы
  --workers 3           сколько чатов качать параллельно
  --wait 1              пауза между запросами в обычном режиме, сек (в takeout — 0)
  --no-takeout          не пытаться включить режим экспорта
  --recent-days 365  --channel-years 5  --thread-cap 3000
  --db tg.db  --session tg_wrapped  --log tg_parse.log
"""
import argparse
import asyncio
import datetime as dt
import json
import logging
import os
import sqlite3
import sys
import time
import zlib

try:
    from telethon import TelegramClient, errors, functions, utils
    from telethon.tl import types as T
except ImportError:
    sys.exit("Нужен telethon: pip install telethon")

log = logging.getLogger("tg")
UTC = dt.timezone.utc
ALL_PHASES = ["account", "dialogs", "info", "private", "mine", "users",
              "recent", "deep", "threads", "reactions", "resolve"]
SKIP_ERRORS = tuple(getattr(errors, n) for n in (
    "ChannelPrivateError", "ChatAdminRequiredError", "UserNotParticipantError",
    "ChannelInvalidError", "PeerIdInvalidError", "ChatIdInvalidError", "MsgIdInvalidError",
    "UserBannedInChannelError", "ChatForbiddenError", "ChannelPublicGroupNaError",
    "BroadcastForbiddenError", "UserIdInvalidError") if hasattr(errors, n))
NET_ERRORS = (ConnectionError, OSError, asyncio.TimeoutError, errors.ServerError,
              errors.RpcCallFailError, errors.TimedOutError)

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS users(
  id INTEGER PRIMARY KEY, first_name TEXT, last_name TEXT, username TEXT, phone TEXT,
  bot INT, deleted INT, premium INT, contact INT, mutual INT,
  about TEXT, common_chats INT, birthday TEXT, raw BLOB, full_raw BLOB, updated TEXT);
CREATE TABLE IF NOT EXISTS chats(
  id INTEGER PRIMARY KEY, kind TEXT, title TEXT, username TEXT, participants INT,
  join_date TEXT, my_role TEXT, linked_chat_id INT, about TEXT,
  in_dialogs INT DEFAULT 0, archived INT, pinned INT, muted INT, unread INT, last_msg_date TEXT,
  raw BLOB, full_raw BLOB, updated TEXT);
CREATE TABLE IF NOT EXISTS messages(
  chat_id INT, id INT, date TEXT, from_id INT, out INT, text TEXT,
  media TEXT, media_dur REAL, media_size INT, file_name TEXT, mime TEXT,
  sticker_alt TEXT, sticker_set INT,
  action TEXT, action_data TEXT,
  reply_to_id INT, reply_to_peer INT, reply_top_id INT,
  fwd_from_id INT, fwd_from_name TEXT, fwd_date TEXT, fwd_from_msg INT,
  via_bot_id INT, edit_date TEXT, views INT, forwards INT, replies INT, post_author TEXT,
  grouped_id INT, pinned INT,
  react_total INT DEFAULT 0, react_can_list INT, my_reactions TEXT, react_full_done INT DEFAULT 0,
  raw BLOB, PRIMARY KEY(chat_id, id));
CREATE INDEX IF NOT EXISTS msg_date ON messages(date);
CREATE INDEX IF NOT EXISTS msg_from ON messages(from_id);
CREATE INDEX IF NOT EXISTS msg_out ON messages(out, chat_id);
CREATE TABLE IF NOT EXISTS reaction_counts(
  chat_id INT, msg_id INT, reaction TEXT, count INT, chosen_order INT,
  PRIMARY KEY(chat_id, msg_id, reaction));
CREATE TABLE IF NOT EXISTS reactions(
  chat_id INT, msg_id INT, peer_id INT, reaction TEXT, date TEXT, big INT, my INT, source TEXT,
  PRIMARY KEY(chat_id, msg_id, peer_id, reaction));
CREATE INDEX IF NOT EXISTS react_peer ON reactions(peer_id);
CREATE TABLE IF NOT EXISTS stories(
  id INTEGER PRIMARY KEY, date TEXT, expire_date TEXT, caption TEXT, views INT,
  reactions INT, pinned INT, raw BLOB);
CREATE TABLE IF NOT EXISTS story_views(
  story_id INT, user_id INT, date TEXT, reaction TEXT, raw BLOB, PRIMARY KEY(story_id, user_id));
CREATE TABLE IF NOT EXISTS misc(key TEXT PRIMARY KEY, raw BLOB, updated TEXT);
CREATE TABLE IF NOT EXISTS tasks(
  key TEXT PRIMARY KEY, offset_id INT DEFAULT 0, count INT DEFAULT 0, done INT DEFAULT 0,
  error TEXT, updated TEXT);
"""

MSG_COLS = ("chat_id id date from_id out text media media_dur media_size file_name mime "
            "sticker_alt sticker_set action action_data reply_to_id reply_to_peer reply_top_id "
            "fwd_from_id fwd_from_name fwd_date fwd_from_msg via_bot_id edit_date views forwards "
            "replies post_author grouped_id pinned react_total react_can_list my_reactions raw").split()


# ---------------------------------------------------------------- утилиты

def now():
    return dt.datetime.now(UTC).isoformat()


def iso(d):
    return d.isoformat() if isinstance(d, dt.datetime) else None


def pack(obj):
    try:
        return zlib.compress(obj.to_json().encode("utf-8"))
    except Exception:
        return None


def jdump(obj):
    try:
        return json.dumps(obj.to_dict(), ensure_ascii=False, default=str)
    except Exception:
        return None


def peer_id(p):
    try:
        return utils.get_peer_id(p) if p is not None else None
    except Exception:
        return None


def fmt_dur(sec):
    sec = int(sec)
    if sec < 60:
        return f"{sec} с"
    if sec < 3600:
        return f"{sec // 60} мин"
    return f"{sec // 3600} ч {sec % 3600 // 60:02d} мин"


def reaction_label(r):
    if isinstance(r, T.ReactionEmoji):
        return r.emoticon
    if isinstance(r, T.ReactionCustomEmoji):
        return f"custom:{r.document_id}"
    if isinstance(r, T.ReactionPaid):
        return "paid"
    return type(r).__name__


def chat_kind(ent):
    if isinstance(ent, T.User):
        if ent.is_self:
            return "saved"
        return "bot" if ent.bot else "private"
    if isinstance(ent, T.Chat):
        return "group"
    if isinstance(ent, T.Channel):
        return "channel" if ent.broadcast else "group"
    return "other"


def ent_title(ent):
    try:
        return utils.get_display_name(ent) or None
    except Exception:
        return None


# ---------------------------------------------------------------- база

class DB:
    def __init__(self, path):
        self.c = sqlite3.connect(path)
        self.c.executescript(SCHEMA)
        self.seen = set()
        self.last_commit = time.monotonic()

    def commit(self, force=False):
        if force or time.monotonic() - self.last_commit > 2:
            self.c.commit()
            self.last_commit = time.monotonic()

    def x(self, sql, args=()):
        return self.c.execute(sql, args)

    # --- сущности
    def save_entity(self, ent):
        if ent is None:
            return
        pid = peer_id(ent)
        if pid is None or pid in self.seen:
            return
        self.seen.add(pid)
        if isinstance(ent, T.User):
            self.x("""INSERT INTO users(id, first_name, last_name, username, phone, bot, deleted,
                      premium, contact, mutual, raw, updated) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                      ON CONFLICT(id) DO UPDATE SET first_name=excluded.first_name,
                      last_name=excluded.last_name, username=excluded.username,
                      phone=COALESCE(excluded.phone, phone), bot=excluded.bot,
                      deleted=excluded.deleted, premium=excluded.premium,
                      contact=excluded.contact, mutual=excluded.mutual, raw=excluded.raw,
                      updated=excluded.updated""",
                   (ent.id, ent.first_name, ent.last_name, ent.username, ent.phone,
                    int(bool(ent.bot)), int(bool(ent.deleted)), int(bool(ent.premium)),
                    int(bool(ent.contact)), int(bool(ent.mutual_contact)), pack(ent), now()))
        elif isinstance(ent, (T.Chat, T.Channel, T.ChatForbidden, T.ChannelForbidden)):
            self.x("""INSERT INTO chats(id, kind, title, username, participants, raw, updated)
                      VALUES(?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET kind=excluded.kind,
                      title=excluded.title, username=excluded.username,
                      participants=COALESCE(excluded.participants, participants),
                      raw=excluded.raw, updated=excluded.updated""",
                   (pid, chat_kind(ent), ent_title(ent), getattr(ent, "username", None),
                    getattr(ent, "participants_count", None), pack(ent), now()))

    def save_dialog(self, d, kind):
        pid, ent = d.id, d.entity
        if isinstance(ent, T.User):
            self.save_entity(ent)
            self.x("""INSERT INTO chats(id, kind, title, username, raw, updated) VALUES(?,?,?,?,?,?)
                      ON CONFLICT(id) DO UPDATE SET kind=excluded.kind, title=excluded.title,
                      username=excluded.username, raw=excluded.raw, updated=excluded.updated""",
                   (pid, kind, d.name, ent.username, pack(ent), now()))
        else:
            self.seen.discard(pid)
            self.save_entity(ent)
        mute = getattr(getattr(d.dialog, "notify_settings", None), "mute_until", None)
        muted = int(bool(mute and mute > dt.datetime.now(UTC)))
        self.x("""UPDATE chats SET in_dialogs=1, archived=?, pinned=?, muted=?, unread=?,
                  last_msg_date=? WHERE id=?""",
               (int(d.folder_id == 1), int(bool(d.pinned)), muted, d.unread_count, iso(d.date), pid))

    # --- сообщения
    def save_messages(self, msgs):
        rows, counts, recent = [], [], []
        for m in msgs:
            try:
                row, c, r = msg_rows(m)
            except Exception as e:  # одно кривое сообщение не должно ронять чат
                log.debug("msg %s: %s", getattr(m, "id", "?"), e)
                continue
            rows.append(row)
            counts += c
            recent += r
            for e in (getattr(m, "sender", None), getattr(m, "chat", None)):
                self.save_entity(e)
            fwd = getattr(m, "forward", None)
            if fwd is not None:
                for attr in ("sender", "chat"):
                    try:
                        self.save_entity(getattr(fwd, attr, None))
                    except Exception:
                        pass
        if rows:
            ph = ",".join("?" * len(MSG_COLS))
            self.c.executemany(
                f"INSERT INTO messages({','.join(MSG_COLS)}) VALUES({ph}) "
                f"ON CONFLICT(chat_id, id) DO UPDATE SET "
                + ",".join(f"{k}=excluded.{k}" for k in MSG_COLS[2:]),
                [tuple(r[k] for k in MSG_COLS) for r in rows])
        if counts:
            self.c.executemany("INSERT OR REPLACE INTO reaction_counts VALUES(?,?,?,?,?)", counts)
        if recent:
            self.c.executemany("""INSERT INTO reactions VALUES(?,?,?,?,?,?,?,?)
                                  ON CONFLICT DO NOTHING""", recent)
        return len(rows)

    # --- задачи
    def task(self, key):
        r = self.x("SELECT offset_id, count, done FROM tasks WHERE key=?", (key,)).fetchone()
        return r or (0, 0, 0)

    def task_set(self, key, offset_id=None, count=None, done=None, error=None):
        self.x("INSERT INTO tasks(key, updated) VALUES(?, ?) ON CONFLICT DO NOTHING", (key, now()))
        sets, args = ["updated=?"], [now()]
        for col, val in (("offset_id", offset_id), ("count", count), ("done", done),
                         ("error", error)):
            if val is not None:
                sets.append(f"{col}=?")
                args.append(val)
        self.x(f"UPDATE tasks SET {','.join(sets)} WHERE key=?", (*args, key))

    def misc(self, key, obj):
        raw = obj if isinstance(obj, bytes) else pack(obj)
        self.x("INSERT OR REPLACE INTO misc VALUES(?,?,?)", (key, raw, now()))


def msg_rows(m):
    """Сообщение -> (строка messages, строки reaction_counts, строки reactions)."""
    cid = m.chat_id
    r = dict.fromkeys(MSG_COLS)
    r.update(chat_id=cid, id=m.id, date=iso(m.date), from_id=m.sender_id, out=int(bool(m.out)),
             react_total=0,
             text=getattr(m, "message", None) or None, raw=pack(m))

    md = getattr(m, "media", None)
    if md is not None:
        if isinstance(md, T.MessageMediaWebPage):
            r["media"] = "webpage"
        else:
            for k in ("voice", "video_note", "sticker", "gif", "photo", "video", "audio", "poll",
                      "dice", "geo", "venue", "contact", "game", "invoice"):
                if getattr(m, k, None):
                    r["media"] = k
                    break
            else:
                r["media"] = "file" if getattr(m, "document", None) else type(md).__name__
            f = m.file
            if f is not None:
                for col, attr in (("media_dur", "duration"), ("media_size", "size"),
                                  ("file_name", "name"), ("mime", "mime_type")):
                    try:
                        r[col] = getattr(f, attr)
                    except Exception:
                        pass
            if r["media"] == "sticker" and m.document:
                for a in m.document.attributes:
                    if isinstance(a, T.DocumentAttributeSticker):
                        r["sticker_alt"] = a.alt
                        r["sticker_set"] = getattr(a.stickerset, "id", None)

    act = getattr(m, "action", None)
    if act is not None:
        r["action"] = type(act).__name__.replace("MessageAction", "")
        r["action_data"] = jdump(act)

    rt = getattr(m, "reply_to", None)
    if isinstance(rt, T.MessageReplyHeader):
        r["reply_to_id"] = rt.reply_to_msg_id
        r["reply_to_peer"] = peer_id(rt.reply_to_peer_id)
        r["reply_top_id"] = rt.reply_to_top_id

    fh = getattr(m, "fwd_from", None)
    if fh is not None:
        r["fwd_from_id"] = peer_id(fh.from_id)
        r["fwd_from_name"] = fh.from_name
        r["fwd_date"] = iso(fh.date)
        r["fwd_from_msg"] = fh.channel_post

    rep = getattr(m, "replies", None)
    r.update(via_bot_id=getattr(m, "via_bot_id", None), edit_date=iso(getattr(m, "edit_date", None)),
             views=getattr(m, "views", None), forwards=getattr(m, "forwards", None),
             replies=getattr(rep, "replies", None), post_author=getattr(m, "post_author", None),
             grouped_id=getattr(m, "grouped_id", None), pinned=int(bool(getattr(m, "pinned", False))))

    counts, recent = [], []
    rx = getattr(m, "reactions", None)
    if rx is not None and rx.results:
        mine = sorted((x for x in rx.results if x.chosen_order is not None),
                      key=lambda x: x.chosen_order)
        r["react_total"] = sum(x.count for x in rx.results)
        r["react_can_list"] = int(bool(rx.can_see_list))
        r["my_reactions"] = " ".join(reaction_label(x.reaction) for x in mine) or None
        counts = [(cid, m.id, reaction_label(x.reaction), x.count, x.chosen_order)
                  for x in rx.results]
        recent = [(cid, m.id, peer_id(x.peer_id), reaction_label(x.reaction), iso(x.date),
                   int(bool(x.big)), int(bool(x.my)), "recent")
                  for x in (rx.recent_reactions or [])]
    return r, counts, recent


# ---------------------------------------------------------------- контекст и надёжность

class Ctx:
    def __init__(self, args, client, db, me):
        self.args, self.client, self.db, self.me = args, client, db, me
        self.tk = None
        self.dialogs = []  # [(dialog, kind)]
        self.ent_cache = {}
        self.t0 = time.monotonic()

    async def init_takeout(self):
        try:
            if self.client.session.takeout_id:
                tk = self.client.takeout(finalize=True)
            else:
                tk = self.client.takeout(finalize=True, contacts=True, users=True, chats=True,
                                         megagroups=True, channels=True, files=False)
            await tk.__aenter__()
            self.tk = tk
            log.info("Takeout включён: история качается без пауз.")
        except errors.TakeoutInitDelayError as e:
            log.warning("Telegram разрешит takeout через %s (в приложение пришёл запрос на экспорт)."
                        " Сейчас качаю в обычном режиме.", fmt_dur(e.seconds))
        except Exception as e:
            log.warning("Takeout не включился (%s: %s), качаю в обычном режиме.",
                        type(e).__name__, e)

    async def finish_takeout(self):
        if self.tk is not None:
            try:
                await self.tk.__aexit__(None, None, None)
                log.info("Takeout завершён.")
            except Exception as e:
                log.warning("Не удалось завершить takeout: %s", e)

    def drop_takeout(self):
        if self.tk is not None:
            log.warning("Takeout больше не принимается, дальше в обычном режиме.")
        self.tk = None
        self.client.session.takeout_id = None

    async def entity(self, cid):
        if cid not in self.ent_cache:
            self.ent_cache[cid] = await self.client.get_input_entity(cid)
        return self.ent_cache[cid]

    async def guard(self, key, fn):
        """Запускает задачу с повторами при сетевых сбоях; любая другая ошибка — в лог и дальше."""
        for attempt in range(8):
            try:
                return await fn()
            except errors.FloodWaitError as e:
                log.warning("%s: FloodWait %s", key, fmt_dur(e.seconds))
                await asyncio.sleep(e.seconds + 5)
            except (errors.TakeoutInvalidError, errors.TakeoutRequiredError):
                self.drop_takeout()
            except SKIP_ERRORS as e:
                log.info("%s: пропуск (%s)", key, type(e).__name__)
                self.db.task_set(key, done=-1, error=type(e).__name__)
                return
            except NET_ERRORS as e:
                pause = min(900, 20 * 2 ** attempt)
                log.warning("%s: сеть (%s: %s), повтор через %s", key, type(e).__name__, e,
                            fmt_dur(pause))
                await asyncio.sleep(pause)
                try:
                    if not self.client.is_connected():
                        await self.client.connect()
                except Exception as ce:
                    log.warning("переподключение не удалось: %s", ce)
            except errors.RPCError as e:  # Telegram отказал — это не баг, просто запишем
                log.warning("%s: Telegram отказал (%s)", key, e)
                self.db.task_set(key, error=f"{type(e).__name__}: {e}"[:500])
                return
            except Exception as e:
                log.exception("%s: ошибка %s: %s", key, type(e).__name__, e)
                self.db.task_set(key, error=f"{type(e).__name__}: {e}"[:500])
                return
            finally:
                self.db.commit()
        log.error("%s: сдался после повторов", key)

    async def pool(self, jobs, title):
        """jobs: [(key, async fn)]. Гоняет в --workers параллельных потоков."""
        jobs = [(k, f) for k, f in jobs if self.db.task(k)[2] == 0]
        if not jobs:
            log.info("%s: всё уже сделано", title)
            return
        log.info("%s: %d задач", title, len(jobs))
        queue = list(reversed(jobs))
        done = [0]

        async def worker():
            while queue:
                key, fn = queue.pop()
                await self.guard(key, fn)
                done[0] += 1
                if done[0] % 25 == 0:
                    log.info("%s: %d/%d, прошло %s", title, done[0], len(jobs),
                             fmt_dur(time.monotonic() - self.t0))

        await asyncio.gather(*(worker() for _ in range(max(1, self.args.workers))))
        self.db.commit(force=True)

    async def history(self, key, ent, name, floor=None, final=True, from_me=False,
                      reply_to=None, cap=None):
        """Качает историю от новых к старым, сохраняя прогресс. Повторный вызов продолжает."""
        offset, count, done = self.db.task(key)
        if done:
            return
        use_tk = self.tk is not None and not from_me and reply_to is None
        src = self.tk if use_tk else self.client
        kw = {"offset_id": offset or 0, "wait_time": 0 if use_tk else self.args.wait}
        if from_me:
            kw["from_user"] = "me"
        if reply_to:
            kw["reply_to"] = reply_to
        t0, batch, exhausted, stopped = time.monotonic(), [], True, False

        def flush():
            nonlocal count, offset, batch
            if batch:
                count += self.db.save_messages(batch)
                offset = batch[-1].id
                self.db.task_set(key, offset_id=offset, count=count)
                self.db.commit()
                batch = []

        async for m in src.iter_messages(ent, **kw):
            if floor is not None and m.date < floor:
                exhausted, stopped = False, True
                break
            batch.append(m)
            if len(batch) >= 200:
                flush()
                if count % 10000 < 200:
                    log.info("  %s: %d…", name, count)
            if cap and count + len(batch) >= cap:
                exhausted = False
                break
        flush()
        finished = exhausted or (stopped and final) or bool(cap and count >= cap)
        if finished:
            self.db.task_set(key, done=1, count=count)
        self.db.commit(force=True)
        if count or finished:
            log.info("  %s: %d%s (%s)", name, count, "" if finished else " (продолжу глубже)",
                     fmt_dur(time.monotonic() - t0))


# ---------------------------------------------------------------- фазы

async def ph_account(ctx):
    c, db, me = ctx.client, ctx.db, ctx.me
    db.save_entity(me)
    db.misc("me", me)

    async def one(key, req, after=None):
        async def fn():
            res = await c(req)
            db.misc(key, res)
            for e in list(getattr(res, "users", []) or []) + list(getattr(res, "chats", []) or []):
                db.save_entity(e)
            if after:
                after(res)
            db.task_set(f"acc:{key}", done=1)
        return (f"acc:{key}", fn)

    def birthdays(res):
        for cb in res.contacts:
            b = cb.birthday
            s = f"{b.day:02d}.{b.month:02d}" + (f".{b.year}" if b.year else "")
            db.x("UPDATE users SET birthday=? WHERE id=?", (s, cb.contact_id))

    jobs = [
        await one("contacts", functions.contacts.GetContactsRequest(hash=0)),
        await one("birthdays", functions.contacts.GetBirthdaysRequest(), birthdays),
        await one("sessions", functions.account.GetAuthorizationsRequest()),
        await one("folders", functions.messages.GetDialogFiltersRequest()),
        await one("stickersets", functions.messages.GetAllStickersRequest(hash=0)),
        await one("recent_stickers", functions.messages.GetRecentStickersRequest(hash=0)),
        await one("faved_stickers", functions.messages.GetFavedStickersRequest(hash=0)),
        await one("saved_gifs", functions.messages.GetSavedGifsRequest(hash=0)),
        await one("stars", functions.payments.GetStarsStatusRequest(peer=T.InputPeerSelf())),
    ]

    async def paged(key, make, items_attr, next_attr="next_offset"):
        async def fn():
            offset, pages = "", []
            for _ in range(200):
                res = await c(make(offset))
                pages.append(res.to_dict())
                for e in list(getattr(res, "users", []) or []) + list(getattr(res, "chats", []) or []):
                    db.save_entity(e)
                offset = getattr(res, next_attr, None)
                if not offset or not getattr(res, items_attr, None):
                    break
            db.misc(key, zlib.compress(json.dumps(pages, default=str, ensure_ascii=False).encode()))
            db.task_set(f"acc:{key}", done=1)
        return (f"acc:{key}", fn)

    jobs.append(await paged("stars_history", lambda o: functions.payments.GetStarsTransactionsRequest(
        peer=T.InputPeerSelf(), offset=o, limit=100), "history"))
    jobs.append(await paged("gifts", lambda o: functions.payments.GetSavedStarGiftsRequest(
        peer=T.InputPeerSelf(), offset=o, limit=100), "gifts"))

    async def stories():
        seen = {}
        for req_cls, pinned in ((functions.stories.GetStoriesArchiveRequest, 0),
                                (functions.stories.GetPinnedStoriesRequest, 1)):
            offset = 0
            for _ in range(500):
                res = await c(req_cls(peer=T.InputPeerSelf(), offset_id=offset, limit=100))
                if not res.stories:
                    break
                for s in res.stories:
                    if not isinstance(s, T.StoryItem):
                        continue
                    v = s.views
                    seen[s.id] = s
                    db.x("""INSERT INTO stories VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE
                            SET views=excluded.views, reactions=excluded.reactions,
                            pinned=MAX(pinned, excluded.pinned), raw=excluded.raw""",
                         (s.id, iso(s.date), iso(s.expire_date), s.caption,
                          getattr(v, "views_count", None), getattr(v, "reactions_count", None),
                          pinned or int(bool(s.pinned)), pack(s)))
                offset = res.stories[-1].id
        db.commit()
        for sid in seen:
            try:
                off = ""
                for _ in range(100):
                    res = await c(functions.stories.GetStoryViewsListRequest(
                        peer=T.InputPeerSelf(), id=sid, offset=off, limit=100))
                    for u in res.users:
                        db.save_entity(u)
                    for v in res.views:
                        uid = peer_id(getattr(v, "peer", None)) or getattr(v, "user_id", None)
                        rx = getattr(v, "reaction", None)
                        db.x("INSERT OR REPLACE INTO story_views VALUES(?,?,?,?,?)",
                             (sid, uid, iso(getattr(v, "date", None)),
                              reaction_label(rx) if rx else None, pack(v)))
                    off = res.next_offset
                    if not off:
                        break
            except Exception as e:  # просмотры старых сторис Telegram часто не отдаёт
                log.debug("story %s views: %s", sid, e)
        db.task_set("acc:stories", done=1)
        log.info("  сторис: %d", len(seen))

    jobs.append(("acc:stories", stories))
    await ctx.pool(jobs, "Аккаунт")


async def ph_dialogs(ctx):
    log.info("Список чатов…")
    ctx.dialogs = []
    async for d in ctx.client.iter_dialogs():
        kind = chat_kind(d.entity)
        ctx.db.save_dialog(d, kind)
        ctx.dialogs.append((d, kind))
    ctx.db.commit(force=True)
    kinds = {}
    for _, k in ctx.dialogs:
        kinds[k] = kinds.get(k, 0) + 1
    log.info("Чатов: %d (%s)", len(ctx.dialogs), ", ".join(f"{k} {v}" for k, v in kinds.items()))


def chats_of(ctx, *kinds):
    return [(d, k) for d, k in ctx.dialogs if k in kinds]


async def ph_info(ctx):
    c, db, me = ctx.client, ctx.db, ctx.me

    def job(d):
        async def fn():
            ent, role, join, linked, about, parts, full_raw = d.entity, None, None, None, None, None, None
            if isinstance(ent, T.Channel):
                full = await c(functions.channels.GetFullChannelRequest(ent))
                for e in full.chats + full.users:
                    db.save_entity(e)
                fc = full.full_chat
                about, parts, full_raw = fc.about, fc.participants_count, pack(full)
                if fc.linked_chat_id:
                    linked = utils.get_peer_id(T.PeerChannel(fc.linked_chat_id))
                try:
                    p = (await c(functions.channels.GetParticipantRequest(
                        ent, T.InputPeerSelf()))).participant
                    role = type(p).__name__.replace("ChannelParticipant", "") or "member"
                    join = iso(getattr(p, "date", None))
                except SKIP_ERRORS:
                    role = "left"
            elif isinstance(ent, T.Chat):
                full = await c(functions.messages.GetFullChatRequest(ent.id))
                for e in full.chats + full.users:
                    db.save_entity(e)
                fc = full.full_chat
                about, full_raw = fc.about, pack(full)
                plist = getattr(fc.participants, "participants", None) or []
                parts = len(plist) or None
                for p in plist:
                    if p.user_id == me.id:
                        role = type(p).__name__.replace("ChatParticipant", "") or "member"
                        join = iso(getattr(p, "date", None))
            db.x("""UPDATE chats SET my_role=?, join_date=?, linked_chat_id=?, about=?,
                    participants=COALESCE(?, participants), full_raw=? WHERE id=?""",
                 (role, join, linked, about, parts, full_raw, d.id))
            db.task_set(f"info:{d.id}", done=1)
        return (f"info:{d.id}", fn)

    await ctx.pool([job(d) for d, _ in chats_of(ctx, "group", "channel")], "Инфо о группах и каналах")


async def ph_private(ctx):
    jobs = []
    for d, k in chats_of(ctx, "private", "bot", "saved"):
        jobs.append((f"hist:{d.id}", (lambda d=d: ctx.history(f"hist:{d.id}", d.entity, d.name))))
    await ctx.pool(jobs, "Личка")


def linked_discussions(ctx):
    """Обсуждения каналов, где ты не состоишь как в обычном чате: {id: название канала}."""
    in_dialogs = {d.id for d, _ in ctx.dialogs}
    rows = ctx.db.x("""SELECT linked_chat_id, title FROM chats
                       WHERE kind='channel' AND in_dialogs=1 AND linked_chat_id IS NOT NULL""").fetchall()
    return {cid: title for cid, title in rows if cid not in in_dialogs}


async def ph_mine(ctx):
    jobs = []
    for d, _ in chats_of(ctx, "group"):
        jobs.append((f"mine:{d.id}", (lambda d=d: ctx.history(
            f"mine:{d.id}", d.entity, f"{d.name} (твои)", from_me=True))))
    for cid, title in linked_discussions(ctx).items():
        async def fn(cid=cid, title=title):
            ent = await ctx.entity(cid)
            await ctx.history(f"mine:{cid}", ent, f"комменты «{title}»", from_me=True)
        jobs.append((f"mine:{cid}", fn))
    await ctx.pool(jobs, "Твои сообщения в группах и комментарии")


async def ph_users(ctx):
    c, db = ctx.client, ctx.db

    def job(d):
        async def fn():
            full = await c(functions.users.GetFullUserRequest(d.entity))
            for u in full.users:
                db.save_entity(u)
            fu = full.full_user
            b = getattr(fu, "birthday", None)
            bday = (f"{b.day:02d}.{b.month:02d}" + (f".{b.year}" if b.year else "")) if b else None
            db.x("""UPDATE users SET about=?, common_chats=?, birthday=COALESCE(?, birthday),
                    full_raw=? WHERE id=?""",
                 (fu.about, fu.common_chats_count, bday, pack(full), d.entity.id))
            db.task_set(f"user:{d.id}", done=1)
        return (f"user:{d.id}", fn)

    await ctx.pool([job(d) for d, _ in chats_of(ctx, "private")
                    if not d.entity.deleted], "Профили собеседников")


def deep_floor(ctx, d, kind):
    row = ctx.db.x("SELECT join_date FROM chats WHERE id=?", (d.id,)).fetchone()
    join = dt.datetime.fromisoformat(row[0]) if row and row[0] else None
    if kind == "channel":
        five = dt.datetime.now(UTC) - dt.timedelta(days=365 * ctx.args.channel_years)
        return max(join, five) if join else five
    return join


async def ph_recent(ctx):
    recent = dt.datetime.now(UTC) - dt.timedelta(days=ctx.args.recent_days)
    jobs = []
    for d, kind in chats_of(ctx, "group", "channel"):
        deep = deep_floor(ctx, d, kind)
        floor, final = (deep, True) if deep and deep > recent else (recent, False)
        jobs.append((f"hist:{d.id}", (lambda d=d, floor=floor, final=final: ctx.history(
            f"hist:{d.id}", d.entity, d.name, floor=floor, final=final))))
    await ctx.pool(jobs, f"Группы и каналы за последние {ctx.args.recent_days} дн.")


async def ph_deep(ctx):
    jobs = []
    for d, kind in chats_of(ctx, "group", "channel"):
        floor = deep_floor(ctx, d, kind)
        jobs.append((f"hist:{d.id}", (lambda d=d, floor=floor: ctx.history(
            f"hist:{d.id}", d.entity, d.name, floor=floor, final=True))))
    await ctx.pool(jobs, "Группы и каналы глубже")


async def ph_threads(ctx):
    disc = set(linked_discussions(ctx))
    disc |= {cid for (cid,) in ctx.db.x(
        "SELECT linked_chat_id FROM chats WHERE kind='channel' AND linked_chat_id IS NOT NULL")}
    tops = set()
    for chat_id, top, rid in ctx.db.x(
            "SELECT chat_id, reply_top_id, reply_to_id FROM messages WHERE out=1 AND "
            "(reply_top_id IS NOT NULL OR reply_to_id IS NOT NULL)"):
        if chat_id in disc:
            tops.add((chat_id, top or rid))
    jobs = []
    for cid, top in sorted(tops):
        key = f"thread:{cid}:{top}"

        async def fn(cid=cid, top=top, key=key):
            ent = await ctx.entity(cid)
            root = await ctx.client.get_messages(ent, ids=top)
            if root:
                ctx.db.save_messages([root])
            await ctx.history(key, ent, f"ветка {cid}/{top}", reply_to=top,
                              cap=ctx.args.thread_cap)
        jobs.append((key, fn))
    await ctx.pool(jobs, "Ветки комментариев")


async def ph_reactions(ctx):
    db, c = ctx.db, ctx.client
    db.x("""UPDATE messages SET react_full_done=1 WHERE out=1 AND react_full_done=0 AND
            (COALESCE(react_total, 0)=0 OR COALESCE(react_can_list, 0)=0 OR react_total <= (SELECT COUNT(*) FROM reactions r
             WHERE r.chat_id=messages.chat_id AND r.msg_id=messages.id))""")
    db.commit(force=True)
    todo = db.x("""SELECT chat_id, id FROM messages WHERE out=1 AND react_full_done=0
                   ORDER BY chat_id, id DESC""").fetchall()
    if not todo:
        log.info("Реакции: всё уже сделано")
        return
    log.info("Полные списки реакций: %d сообщений", len(todo))
    by_chat = {}
    for cid, mid in todo:
        by_chat.setdefault(cid, []).append(mid)

    def job(cid, mids):
        key = f"react:{cid}"

        async def fn():
            ent = await ctx.entity(cid)
            for i, mid in enumerate(mids, 1):
                off, rows = None, []
                for _ in range(100):
                    res = await c(functions.messages.GetMessageReactionsListRequest(
                        peer=ent, id=mid, limit=100, offset=off))
                    for e in list(res.users) + list(res.chats):
                        db.save_entity(e)
                    rows += [(cid, mid, peer_id(x.peer_id), reaction_label(x.reaction), iso(x.date),
                              int(bool(x.big)), int(bool(x.my)), "full") for x in res.reactions]
                    off = res.next_offset
                    if not off or not res.reactions:
                        break
                db.c.executemany("INSERT OR REPLACE INTO reactions VALUES(?,?,?,?,?,?,?,?)", rows)
                db.x("UPDATE messages SET react_full_done=1 WHERE chat_id=? AND id=?", (cid, mid))
                db.commit()
                if not ctx.tk:
                    await asyncio.sleep(ctx.args.wait)
            db.task_set(key, done=1)
            log.info("  реакции в %s: %d сообщ.", cid, len(mids))
        return (key, fn)

    for cid in by_chat:  # прошлый прогон мог остановиться посреди чата
        db.x("DELETE FROM tasks WHERE key=?", (f"react:{cid}",))
    await ctx.pool([job(cid, mids) for cid, mids in by_chat.items()], "Реакции")


async def ph_resolve(ctx):
    db, c = ctx.db, ctx.client
    ids = {i for (i,) in db.x("""
        SELECT peer_id FROM reactions UNION SELECT from_id FROM messages
        UNION SELECT fwd_from_id FROM messages UNION SELECT user_id FROM story_views""")
        if i and i > 0}
    ids -= {i for (i,) in db.x("SELECT id FROM users")}
    if not ids:
        return
    log.info("Имена для %d пользователей…", len(ids))
    inputs = []
    for i in ids:
        try:
            inputs.append(await c.get_input_entity(i))
        except Exception:
            pass
    inputs = [x for x in inputs if isinstance(x, T.InputPeerUser)]

    async def fn():
        for k in range(0, len(inputs), 100):
            chunk = [T.InputUser(x.user_id, x.access_hash) for x in inputs[k:k + 100]]
            for u in await c(functions.users.GetUsersRequest(chunk)):
                db.save_entity(u)
            db.commit()
    await ctx.guard("resolve", fn)
    log.info("  найдено %d из %d", len(inputs), len(ids))


PHASES = {"account": ph_account, "dialogs": ph_dialogs, "info": ph_info, "private": ph_private,
          "mine": ph_mine, "users": ph_users, "recent": ph_recent, "deep": ph_deep,
          "threads": ph_threads, "reactions": ph_reactions, "resolve": ph_resolve}


# ---------------------------------------------------------------- main

def summary(db):
    out = []
    for t in ("messages", "users", "chats", "reactions", "reaction_counts", "stories"):
        out.append(f"{t} {db.x(f'SELECT COUNT(*) FROM {t}').fetchone()[0]}")
    mine = db.x("SELECT COUNT(*) FROM messages WHERE out=1").fetchone()[0]
    done, failed, open_ = db.x("""SELECT SUM(done=1), SUM(done=-1 OR error IS NOT NULL),
                                  SUM(done=0) FROM tasks""").fetchone()
    return (" | ".join(out) + f" | твоих сообщений {mine}"
            + f"\nзадачи: готово {done or 0}, с ошибками/пропуском {failed or 0}, не доделано {open_ or 0}")


async def amain(args):
    db = DB(args.db)
    api_id = os.environ.get("TG_API_ID") or input("api_id: ").strip()
    api_hash = os.environ.get("TG_API_HASH") or input("api_hash: ").strip()
    client = TelegramClient(args.session, int(api_id), api_hash,
                            flood_sleep_threshold=24 * 3600, connection_retries=None,
                            retry_delay=10, request_retries=10, auto_reconnect=True)
    await client.start()
    me = await client.get_me()
    log.info("Вошёл как %s. База: %s", utils.get_display_name(me), os.path.abspath(args.db))
    db.x("INSERT OR REPLACE INTO meta VALUES('me_id', ?)", (str(me.id),))
    db.x("INSERT OR REPLACE INTO meta VALUES('last_run', ?)", (now(),))
    ctx = Ctx(args, client, db, me)
    phases = args.only.split(",") if args.only else ALL_PHASES
    unknown = [p for p in phases if p not in PHASES]
    if unknown:
        sys.exit(f"Неизвестные фазы: {unknown}. Есть: {', '.join(ALL_PHASES)}")
    if "dialogs" not in phases and any(p not in ("account", "resolve") for p in phases):
        phases = ["dialogs"] + phases  # остальным фазам нужен список чатов
    try:
        if not args.no_takeout:
            await ctx.init_takeout()
        for p in phases:
            log.info("=== %s (прошло %s)", p, fmt_dur(time.monotonic() - ctx.t0))
            try:
                await PHASES[p](ctx)
            except NET_ERRORS as e:
                log.error("фаза %s прервалась из-за сети (%s), иду дальше", p, e)
            except Exception as e:
                log.exception("фаза %s упала: %s, иду дальше", p, e)
            db.commit(force=True)
        if phases == ALL_PHASES and not db.x("SELECT 1 FROM tasks WHERE done=0").fetchone():
            await ctx.finish_takeout()
    finally:
        db.commit(force=True)
        try:
            await client.disconnect()
        except Exception:
            pass
    log.info("Готово за %s.\n%s", fmt_dur(time.monotonic() - ctx.t0), summary(db))


def main():
    p = argparse.ArgumentParser(description="Выгрузка своих данных Telegram в SQLite")
    p.add_argument("--db", default="tg.db")
    p.add_argument("--session", default="tg_wrapped")
    p.add_argument("--log", default="tg_parse.log")
    p.add_argument("--only", default="")
    p.add_argument("--workers", type=int, default=3)
    p.add_argument("--wait", type=float, default=1.0)
    p.add_argument("--no-takeout", action="store_true")
    p.add_argument("--recent-days", type=int, default=365)
    p.add_argument("--channel-years", type=int, default=5)
    p.add_argument("--thread-cap", type=int, default=3000)
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args()

    try:
        sys.stdout.reconfigure(errors="replace")
    except AttributeError:
        pass
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%H:%M:%S")
    fh = logging.FileHandler(args.log, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    root.setLevel(logging.DEBUG if args.verbose else logging.INFO)
    root.addHandler(fh)
    root.addHandler(sh)
    logging.getLogger("telethon").setLevel(logging.WARNING)

    try:
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        print("\nОстановлено. Всё скачанное в базе; запусти ту же команду, чтобы продолжить.")


if __name__ == "__main__":
    main()
