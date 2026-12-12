#!/usr/bin/env python3
"""
tg_comments.py: докачивает твои комментарии под постами каналов в tg.db и показывает,
что нашлось по каждому каналу.

Почему отдельно: tg_parse искал комментарии поиском по автору внутри чата обсуждения.
Если обсуждение — закрытая группа, в которой ты не состоишь, Telegram такой поиск не
пускает, хотя ветки под постами видны. Здесь два способа:
  1) поиск твоих сообщений в чате обсуждения (быстро, за всё время);
  2) если поиск не пустили — проход по веткам комментариев под постами канала
     (по одному запросу на пост; берутся последние --posts постов с комментариями).

  python tg_comments.py                  # все каналы, на которые ты подписан
  python tg_comments.py --deep           # способ 2 для всех каналов, даже где поиск сработал
  python tg_comments.py --posts 1000     # сколько последних постов с комментариями смотреть
  python tg_comments.py --channel "Артифекс"   # только каналы с таким текстом в названии
Прервался — запусти снова, пройденные ветки повторно не качаются.
"""
import argparse
import asyncio
import logging
import os
import sys
import time

import tg_parse as P
from tg_parse import errors, functions, utils, T

log = logging.getLogger("tg")


def count_mine(db, chat_id):
    return db.x("SELECT COUNT(*), COALESCE(MAX(react_total), 0) FROM messages "
                "WHERE chat_id=? AND out=1 AND action IS NULL", (chat_id,)).fetchone()


async def linked_of(ctx, d):
    row = ctx.db.x("SELECT linked_chat_id FROM chats WHERE id=?", (d.id,)).fetchone()
    if row and row[0]:
        return row[0]
    full = await ctx.client(functions.channels.GetFullChannelRequest(d.entity))
    for e in full.chats + full.users:
        ctx.db.save_entity(e)
    linked = full.full_chat.linked_chat_id
    linked = utils.get_peer_id(T.PeerChannel(linked)) if linked else 0
    ctx.db.x("UPDATE chats SET linked_chat_id=? WHERE id=?", (linked or None, d.id))
    ctx.db.commit(force=True)
    return linked


async def by_search(ctx, linked, args):
    """Способ 1: поиск своих сообщений в чате обсуждения. Возвращает (найдено, ошибка)."""
    try:
        ent = await ctx.client.get_input_entity(linked)
        batch, n = [], 0
        async for m in ctx.client.iter_messages(ent, from_user="me", wait_time=args.wait):
            batch.append(m)
            if len(batch) >= 100:
                n += ctx.db.save_messages(batch)
                ctx.db.commit()
                batch = []
        n += ctx.db.save_messages(batch)
        ctx.db.commit(force=True)
        return n, None
    except Exception as e:
        return 0, type(e).__name__


async def by_threads(ctx, d, args):
    """Способ 2: ветки комментариев под последними постами канала, оставляем только твои."""
    posts = []
    async for m in ctx.client.iter_messages(d.entity, wait_time=args.wait):
        if m.replies and m.replies.replies:
            posts.append(m)
            if len(posts) >= args.posts:
                break
    found, done = 0, 0
    t0 = time.monotonic()
    for i, post in enumerate(posts, 1):
        key = f"replies:{d.id}:{post.id}"
        if ctx.db.task(key)[2]:
            continue
        mine, seen = [], 0
        try:
            async for m in ctx.client.iter_messages(d.entity, reply_to=post.id, wait_time=args.wait):
                seen += 1
                if m.out:
                    mine.append(m)
                if seen >= args.thread_cap:
                    break
        except errors.FloodWaitError as e:
            log.warning("FloodWait %s", P.fmt_dur(e.seconds))
            await asyncio.sleep(e.seconds + 5)
            continue
        except Exception as e:
            log.info("  пост %s: %s", post.id, type(e).__name__)
            ctx.db.task_set(key, done=-1, error=type(e).__name__)
            continue
        if mine:
            ctx.db.save_messages(mine)
            found += len(mine)
        ctx.db.task_set(key, done=1, count=len(mine))
        ctx.db.commit()
        done += 1
        if i % 25 == 0:
            log.info("  %s: %d/%d постов, твоих комментариев %d (%s)", d.name, i, len(posts), found,
                     P.fmt_dur(time.monotonic() - t0))
    ctx.db.commit(force=True)
    return found, len(posts)


async def amain(args):
    db = P.DB(args.db)
    api_id = os.environ.get("TG_API_ID") or input("api_id: ").strip()
    api_hash = os.environ.get("TG_API_HASH") or input("api_hash: ").strip()
    client = P.TelegramClient(args.session, int(api_id), api_hash, flood_sleep_threshold=24 * 3600,
                              connection_retries=None, retry_delay=10, request_retries=10)
    await client.start()
    me = await client.get_me()
    args.workers = 1
    ctx = P.Ctx(args, client, db, me)
    report = []
    try:
        await P.ph_dialogs(ctx)
        channels = [d for d, k in ctx.dialogs if k == "channel"
                    and (not args.channel or args.channel.lower() in (d.name or "").lower())]
        log.info("Каналов: %d", len(channels))
        for i, d in enumerate(channels, 1):
            try:
                linked = await linked_of(ctx, d)
            except Exception as e:
                report.append((d.name, "не удалось узнать обсуждение", type(e).__name__, 0, 0))
                continue
            if not linked:
                continue  # комментарии в канале выключены
            before = count_mine(db, linked)[0]
            n1, err = await by_search(ctx, linked, args)
            method = "поиск" if err is None else f"поиск не пустили ({err})"
            if err is not None or args.deep:
                n2, posts = await by_threads(ctx, d, args)
                method += f" + ветки под {posts} постами"
            total, best = count_mine(db, linked)
            report.append((d.name, method, f"+{total - before}" if total > before else "", total, best))
            log.info("[%d/%d] %s: твоих комментариев %d (%s)", i, len(channels), d.name, total, method)
    finally:
        db.commit(force=True)
        await client.disconnect()

    print("\nКанал | как искали | новых | всего твоих комментариев | макс. реакций на одном")
    for name, method, new, total, best in sorted(report, key=lambda r: -r[3]):
        print(f"{name[:32]:<32} | {method} | {new or '0'} | {total} | {best}")
    print("\nГотово. Перегенерируй отчёт: python3 tg_report.py")


def main():
    p = argparse.ArgumentParser(description="Докачать свои комментарии под постами каналов")
    p.add_argument("--db", default="tg.db")
    p.add_argument("--session", default="tg_wrapped")
    p.add_argument("--wait", type=float, default=1.0)
    p.add_argument("--posts", type=int, default=500, help="сколько последних постов с комментариями смотреть")
    p.add_argument("--thread-cap", type=int, default=3000, help="максимум комментариев в одной ветке")
    p.add_argument("--deep", action="store_true", help="смотреть ветки даже там, где поиск сработал")
    p.add_argument("--channel", default="", help="только каналы с этим текстом в названии")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S",
                        stream=sys.stdout)
    logging.getLogger("telethon").setLevel(logging.WARNING)
    try:
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        print("\nОстановлено. Запусти снова — продолжит.")


if __name__ == "__main__":
    main()
