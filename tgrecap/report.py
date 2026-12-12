"""
Итоги по базе выгрузки: считает статистику за каждый год и за всё время и собирает один
HTML-файл, который открывается в браузере без сервера. Всё считается локально.
"""
import argparse
import asyncio
import base64
import collections
import datetime as dt
import json
import re
import sqlite3
import statistics
import sys
import zlib
import os

STOPWORDS = set("""
это этот эта эти этого этой этом этих этим тоже если когда только есть было была были
будет будут быть просто сейчас можно нужно надо меня тебя тебе мной тобой него нему неё
нее ними себя себе свой свою своё свои какой какая какое какие потом вообще очень даже
чтобы через после перед между куда откуда почему зачем тогда теперь всего всех всем
который которая которое которые также ещё более менее чего чем нибудь там тут вот как
так что кто где уже еще ну да нет не ни на но за по из от до для при про без над под
типа короче вроде просто пока либо хотя пусть именно реально кстати вообщем вобщем
that this with have from what just like your about there they will would been were
when which their them then than also into more some here dont it's https http www
""".split())
WORD_RE = re.compile(r"[a-zа-яё]+")
URL_RE = re.compile(r"(https?://|www\.|t\.me/)\S+", re.I)
EMOJI_RE = re.compile("[\U0001F300-\U0001F64F\U0001F680-\U0001F6FF\U0001F900-\U0001F9FF"
                      "\U0001FA70-\U0001FAFF☀-➿]")
GAP = 6 * 3600          # пауза, после которой разговор считается новым
REPLY_CAP = 6 * 3600    # ответы дольше этого не считаем «временем ответа»


class Report:
    def __init__(self, db, tz, top, with_bots=False, with_saved=False):
        self.c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        self.tz = dt.timezone(dt.timedelta(hours=tz))
        self.tz_min = int(round(tz * 60))
        self.top = top
        row = self.c.execute("SELECT value FROM meta WHERE key='me_id'").fetchone()
        if not row:
            sys.exit("В базе нет me_id: это точно tg.db от tg_parse.py?")
        self.me = int(row[0])
        self.users = {}
        for uid, fn, ln, un, deleted in self.c.execute(
                "SELECT id, first_name, last_name, username, deleted FROM users"):
            name = " ".join(x for x in (fn, ln) if x) or (f"@{un}" if un else None)
            self.users[uid] = name or ("Удалённый аккаунт" if deleted else None)
        self.chats = {cid: (title, kind) for cid, title, kind in
                      self.c.execute("SELECT id, title, kind FROM chats")}
        self.private = {cid for cid, (_, k) in self.chats.items() if k == "private"}
        self.groups = {cid for cid, (_, k) in self.chats.items() if k == "group"}
        self.discussions = {}  # id чата обсуждения -> id канала
        for cid, linked in self.c.execute(
                "SELECT id, linked_chat_id FROM chats WHERE kind='channel' AND linked_chat_id IS NOT NULL"):
            self.discussions[linked] = cid
        self.first_private = dict(self.c.execute(
            "SELECT chat_id, MIN(date) FROM messages WHERE chat_id IN (SELECT id FROM chats "
            "WHERE kind='private') AND action IS NULL GROUP BY chat_id"))
        me_name = self.users.get(self.me) or "ты"
        self.me_name = me_name.split()[0]
        # боты и «Избранное» не попадают в статистику (флаги --with-bots / --with-saved)
        self.c.execute("CREATE TEMP TABLE skip(id INTEGER PRIMARY KEY)")
        self.c.execute("CREATE TEMP TABLE bots(id INTEGER PRIMARY KEY)")
        kinds = {k for k, on in (("bot", not with_bots), ("saved", not with_saved)) if on}
        self.c.executemany("INSERT INTO skip VALUES(?)",
                           [(cid,) for cid, (_, k) in self.chats.items() if k in kinds])
        if not with_bots:
            self.c.execute("INSERT INTO bots SELECT id FROM users WHERE bot=1")
        self.bot_ids = {i for (i,) in self.c.execute("SELECT id FROM bots")}
        self.stk = self._sticker_docs()
        self.custom_text = self._custom_entities()

    def _sticker_docs(self):
        """(chat_id, msg_id) -> (id файла стикера, mime, id стикерпака) из сохранённого raw."""
        out = {}
        for cid, mid, raw in self.c.execute(
                "SELECT chat_id, id, raw FROM messages WHERE media='sticker' AND raw IS NOT NULL"):
            try:
                doc = json.loads(zlib.decompress(raw)).get("media", {}).get("document", {})
            except Exception:
                continue
            if doc.get("id"):
                out[(cid, mid)] = (str(doc["id"]), doc.get("mime_type") or "")
        return out

    def _custom_entities(self):
        """(chat_id, msg_id) -> [(offset, length, id эмодзи)] для кастомных эмодзи в твоих сообщениях."""
        out = {}
        for cid, mid, raw in self.c.execute(
                "SELECT chat_id, id, raw FROM messages WHERE out=1 AND text IS NOT NULL AND raw IS NOT NULL"):
            try:
                data = zlib.decompress(raw)
                if b"MessageEntityCustomEmoji" not in data:
                    continue
                ents = json.loads(data).get("entities") or []
            except Exception:
                continue
            spans = [(e["offset"], e["length"], str(e["document_id"])) for e in ents
                     if e.get("_") == "MessageEntityCustomEmoji" and e.get("document_id")]
            if spans:
                out[(cid, mid)] = spans
        return out

    # --- имена
    def name(self, pid):
        if pid is None:
            return "Неизвестно"
        if pid in self.users and self.users[pid]:
            return self.users[pid]
        if pid in self.chats and self.chats[pid][0]:
            return self.chats[pid][0]
        return "Скрытый пользователь"

    def person(self, pid, **extra):
        return dict(id=pid, name=self.name(pid), **extra)

    def local(self, iso):
        return dt.datetime.fromisoformat(iso).astimezone(self.tz)

    # --- период
    def bounds(self, year):
        if year is None:
            return "0000", "9999"
        a = dt.datetime(year, 1, 1, tzinfo=self.tz).astimezone(dt.timezone.utc).isoformat()
        b = dt.datetime(year + 1, 1, 1, tzinfo=self.tz).astimezone(dt.timezone.utc).isoformat()
        return a, b

    def daily(self):
        """По дням (в поясе отчёта): [отправлено, получено в личке, минут звонков, реакций тебе]
        и разбивка дня по чатам — для календаря активности."""
        shift = f"{'+' if self.tz_min >= 0 else '-'}{abs(self.tz_min)} minutes"
        days = collections.defaultdict(lambda: [0, 0, 0, 0])
        per = collections.defaultdict(dict)
        day = "substr(datetime(date, ?), 1, 10)"
        for d, cid, n in self.c.execute(
                f"SELECT {day}, chat_id, COUNT(*) FROM messages WHERE out=1 AND action IS NULL "
                f"AND chat_id NOT IN (SELECT id FROM skip) GROUP BY 1, 2", (shift,)):
            if d:
                days[d][0] += n
                per[d].setdefault(cid, [0, 0, 0, 0])[0] += n
        for d, cid, n in self.c.execute(
                f"SELECT {day}, chat_id, COUNT(*) FROM messages WHERE out=0 AND action IS NULL "
                f"AND chat_id IN (SELECT id FROM chats WHERE kind='private') GROUP BY 1, 2", (shift,)):
            if d:
                days[d][1] += n
                per[d].setdefault(cid, [0, 0, 0, 0])[1] += n
        for d, cid, ad in self.c.execute(
                f"SELECT {day}, chat_id, action_data FROM messages WHERE action='PhoneCall'", (shift,)):
            try:
                sec = json.loads(ad or "{}").get("duration") or 0
            except json.JSONDecodeError:
                sec = 0
            if d and sec:
                days[d][2] += sec
                per[d].setdefault(cid, [0, 0, 0, 0])[3] += sec
        for d, cid, n in self.c.execute(
                """SELECT substr(datetime(m.date, ?), 1, 10), m.chat_id, SUM(rc.count) FROM reaction_counts rc
                   JOIN messages m ON m.chat_id=rc.chat_id AND m.id=rc.msg_id
                   WHERE m.out=1 AND m.chat_id NOT IN (SELECT id FROM skip) GROUP BY 1, 2""", (shift,)):
            if d and n:
                days[d][3] += n
                per[d].setdefault(cid, [0, 0, 0, 0])[2] += n
        index, chats = {}, []

        def ix(pid):
            if pid not in index:
                index[pid] = len(chats)
                chats.append([pid, "ты сам" if pid == self.me else self.name(pid)])
            return index[pid]

        # по каждому дню — все чаты: [индекс, отправлено, получено, реакций тебе, секунд звонков]
        by_day = {d: [[ix(cid), *v] for cid, v in sorted(cs.items(), key=lambda kv: -(kv[1][0] + kv[1][1]))]
                  for d, cs in per.items()}
        # кто ставил реакции на твои сообщения этого дня: [индекс человека, всего,
        # [[индекс чата, сколько], ...], [[реакция, сколько], ...]] + сколько без известного автора
        who = collections.defaultdict(lambda: collections.defaultdict(
            lambda: [0, collections.Counter(), collections.Counter()]))
        for d, pid, cid, emo, n in self.c.execute(
                """SELECT substr(datetime(m.date, ?), 1, 10), r.peer_id, r.chat_id, r.reaction, COUNT(*)
                   FROM reactions r JOIN messages m ON m.chat_id=r.chat_id AND m.id=r.msg_id
                   WHERE m.out=1 AND m.chat_id NOT IN (SELECT id FROM skip)
                   AND r.peer_id IS NOT NULL AND r.peer_id NOT IN (SELECT id FROM bots)
                   GROUP BY 1, 2, 3, 4""", (shift,)):
            if not d:
                continue
            e = who[d][pid]
            e[0] += n
            e[1][cid] += n
            e[2]["⭐" if emo == "paid" else emo] += n
        rx_by_day, rx_unknown = {}, {}
        for d, people in who.items():
            rx_by_day[d] = [[ix(pid), e[0], [[ix(c), k] for c, k in e[1].most_common()], e[2].most_common(5)]
                            for pid, e in sorted(people.items(), key=lambda kv: -kv[1][0])]
        for d, v in days.items():
            known = sum(r[1] for r in rx_by_day.get(d, []))
            if v[3] > known:
                rx_unknown[d] = v[3] - known
        for v in days.values():
            v[2] = round(v[2] / 60)
        return dict(days=dict(days), chats=chats, per=by_day, rx=rx_by_day, rx_unknown=rx_unknown)

    def years(self):
        ys = sorted({self.local(d).year for (d,) in self.c.execute(
            "SELECT date FROM messages WHERE out=1 AND rowid % 50 = 0 UNION "
            "SELECT MIN(date) FROM messages WHERE out=1 UNION SELECT MAX(date) FROM messages WHERE out=1")
            if d})
        return list(range(ys[0], ys[-1] + 1)) if ys else []

    def top_stickers(self, a, b, by_alt):
        sent, recv, meta = collections.Counter(), collections.Counter(), {}
        for cid, mid, alt, out in self.c.execute(
                "SELECT chat_id, id, sticker_alt, out FROM messages WHERE media='sticker' "
                "AND date>=? AND date<? AND chat_id NOT IN (SELECT id FROM skip)", (a, b)):
            info = self.stk.get((cid, mid))
            if not info:
                continue
            doc, mime = info
            meta.setdefault(doc, dict(doc=doc, mime=mime, alt=alt, chat=cid, msg=mid))
            if out:
                sent[doc] += 1
            elif cid in self.private:
                recv[doc] += 1
        if not sent:  # в базе нет raw — показываем хотя бы эмодзи стикеров
            return [dict(doc=None, alt=e, n=n) for e, n in by_alt.most_common(self.top)], []
        return ([dict(meta[d], n=n) for d, n in sent.most_common(self.top)],
                [dict(meta[d], n=n) for d, n in recv.most_common(self.top)])

    def compute(self, year):
        a, b = self.bounds(year)
        q = lambda sql, args=(): self.c.execute(sql, (a, b, *args)).fetchall()
        top = self.top
        D = {"year": year}

        # ---------- твои сообщения
        rows = q("""SELECT chat_id, id, date, text, media, media_dur, sticker_alt, action,
                    action_data, fwd_from_id, edit_date FROM messages
                    WHERE out=1 AND date>=? AND date<? AND chat_id NOT IN (SELECT id FROM skip) ORDER BY date""")
        msgs = [r for r in rows if r[7] is None]
        calls = [r for r in rows if r[7] == "PhoneCall"]
        if not msgs:
            return None
        chars = sum(len(r[3] or "") for r in msgs)
        days = collections.Counter()
        heat = [[0] * 24 for _ in range(7)]
        months = collections.Counter()
        per_chat = collections.Counter()
        media = collections.Counter()
        stickers = collections.Counter()
        fwd = collections.Counter()
        words, emojis = collections.Counter(), collections.Counter()
        voice_sec = circle_sec = 0
        edited = 0
        longest = None
        day_chat = collections.defaultdict(collections.Counter)
        for cid, mid, date, text, med, dur, alt, _, _, fwd_id, edit in msgs:
            t = self.local(date)
            days[t.date()] += 1
            day_chat[t.date()][cid] += 1
            heat[t.weekday()][t.hour] += 1
            months[t.month if year else t.year] += 1
            per_chat[cid] += 1
            if med and med != "webpage":
                media[med] += 1
            if med == "voice":
                voice_sec += dur or 0
            if med == "video_note":
                circle_sec += dur or 0
            if med == "sticker" and alt:
                stickers[alt] += 1
            if fwd_id:
                fwd[fwd_id] += 1
                continue
            if edit:
                edited += 1
            if text:
                low = URL_RE.sub(" ", text.lower())
                words.update(w for w in WORD_RE.findall(low) if len(w) >= 4 and w not in STOPWORDS)
                plain = text
                spans = self.custom_text.get((cid, mid))
                if spans:  # кастомные эмодзи считаем по их id, а символ-заглушку под ними убираем
                    u = text.encode("utf-16-le")
                    for off, ln, doc in sorted(spans, reverse=True):
                        u = u[:off * 2] + u[(off + ln) * 2:]
                        emojis["custom:" + doc] += 1
                    plain = u.decode("utf-16-le", errors="ignore")
                emojis.update(e for e in EMOJI_RE.findall(plain) if not 0x1F3FB <= ord(e) <= 0x1F3FF)
                if longest is None or len(text) > len(longest[3]):
                    longest = (cid, mid, date, text)

        streak = best = 0
        prev = None
        best_end = None
        for d in sorted(days):
            streak = streak + 1 if prev and (d - prev).days == 1 else 1
            if streak > best:
                best, best_end = streak, d
            prev = d
        top_day, top_day_n = days.most_common(1)[0]
        period_days = 366 if year and (year % 4 == 0) else 365
        if year is None:
            period_days = (max(days) - min(days)).days + 1
        elif year == dt.date.today().year:
            period_days = (dt.date.today() - dt.date(year, 1, 1)).days + 1
        first = msgs[0]
        own = [r for r in msgs if not r[9]]
        D["main"] = dict(
            sent=len(msgs), chars=chars, pages=chars // 1800, active_days=len(days),
            period_days=period_days, streak=best,
            streak_end=best_end.isoformat() if best_end else None,
            chats=len(per_chat), edited_pct=round(edited * 100 / max(1, len(own)), 1),
            top_day=top_day.isoformat(), top_day_n=top_day_n,
            top_day_chat=self.name(day_chat[top_day].most_common(1)[0][0]),
            night_pct=round(sum(heat[w][h] for w in range(7) for h in range(0, 5)) * 100 / len(msgs), 1),
            first=dict(text=(first[3] or "")[:280], date=first[2], chat=self.name(first[0]),
                       media=first[4]),
            longest=dict(len=len(longest[3]), text=longest[3][:600], date=longest[2],
                         chat=self.name(longest[0])) if longest else None,
        )
        D["heat"] = heat
        D["timeline"] = [dict(k=k, v=months[k]) for k in (range(1, 13) if year else sorted(months))]
        D["media"] = dict(media.most_common())
        D["voice_min"] = round(voice_sec / 60)
        D["circle_min"] = round(circle_sec / 60)
        D["stickers"], D["stickers_in"] = self.top_stickers(a, b, stickers)
        D["words"] = words.most_common(top)
        D["emojis"] = emojis.most_common(top)
        D["forwards"] = [self.person(pid, n=n) for pid, n in fwd.most_common(top + len(self.bot_ids))
                         if pid not in self.bot_ids][:top]

        # ---------- личка: близкие люди, скорость ответа, кто начинает
        prow = q("""SELECT chat_id, date, out FROM messages WHERE action IS NULL AND
                    date>=? AND date<? AND chat_id IN (SELECT id FROM chats WHERE kind='private')
                    ORDER BY chat_id, date""")
        stat = collections.defaultdict(lambda: dict(me=0, them=0, my_rt=[], their_rt=[],
                                                    me_start=0, them_start=0, night=0))
        month_people = collections.defaultdict(collections.Counter)
        last = {}
        for cid, date, out in prow:
            t = dt.datetime.fromisoformat(date)
            s = stat[cid]
            s["me" if out else "them"] += 1
            lt = self.local(date)
            if lt.hour < 5:
                s["night"] += 1
            month_people[lt.month if year else lt.year][cid] += 1
            if cid in last:
                pt, pout = last[cid]
                gap = (t - pt).total_seconds()
                if gap >= GAP:
                    s["me_start" if out else "them_start"] += 1
                elif pout != out and gap <= REPLY_CAP:
                    s["my_rt" if out else "their_rt"].append(gap)
            else:
                s["me_start" if out else "them_start"] += 1
            last[cid] = (t, out)
        people = []
        for cid, s in sorted(stat.items(), key=lambda kv: -(kv[1]["me"] + kv[1]["them"]))[:top]:
            med = lambda xs: round(statistics.median(xs)) if len(xs) >= 5 else None
            people.append(self.person(
                cid, me=s["me"], them=s["them"], my_rt=med(s["my_rt"]), their_rt=med(s["their_rt"]),
                me_start=s["me_start"], them_start=s["them_start"], night=s["night"]))
        D["people"] = people
        all_my_rt = [x for s in stat.values() for x in s["my_rt"]]
        all_their_rt = [x for s in stat.values() for x in s["their_rt"]]
        D["rt"] = dict(mine=round(statistics.median(all_my_rt)) if all_my_rt else None,
                       theirs=round(statistics.median(all_their_rt)) if all_their_rt else None)
        D["night_owls"] = [self.person(cid, n=s["night"]) for cid, s in
                           sorted(stat.items(), key=lambda kv: -kv[1]["night"])[:top] if s["night"]]
        for p in D["timeline"]:
            mp = month_people.get(p["k"])
            if mp:
                pid, n = mp.most_common(1)[0]
                p["who"] = self.person(pid, n=n)
        D["new_people"] = [self.person(cid, n=stat[cid]["me"] + stat[cid]["them"])
                           for cid, first in self.first_private.items() if a <= first < b and cid in stat]
        D["new_people"].sort(key=lambda p: -p["n"])
        D["new_people"] = D["new_people"][:top]

        # ---------- группы
        grp = q("""SELECT chat_id, COUNT(*), SUM(out) FROM messages WHERE date>=? AND date<? AND
                   action IS NULL AND chat_id IN (SELECT id FROM chats WHERE kind='group')
                   AND (from_id IS NULL OR from_id NOT IN (SELECT id FROM bots))
                   GROUP BY chat_id""")
        grp = [g for g in grp if g[0] not in self.discussions]
        grp.sort(key=lambda g: -(g[2] or 0))
        D["groups"] = [dict(id=cid, name=self.name(cid), total=n, mine=m or 0,
                            share=round((m or 0) * 100 / max(1, n), 1)) for cid, n, m in grp[:top]]
        D["replied_by"] = [self.person(pid, n=n) for pid, n in q(
            """SELECT m.from_id, COUNT(*) FROM messages m JOIN messages p ON p.chat_id=m.chat_id
               AND p.id=m.reply_to_id WHERE m.date>=? AND m.date<? AND p.out=1 AND m.out=0
               AND m.from_id IS NOT NULL AND m.from_id != ? AND m.from_id NOT IN (SELECT id FROM bots)
               AND m.chat_id NOT IN (SELECT id FROM skip) GROUP BY m.from_id
               ORDER BY 2 DESC LIMIT ?""", (self.me, top))]
        D["you_reply"] = [self.person(pid, n=n) for pid, n in q(
            """SELECT p.from_id, COUNT(*) FROM messages m JOIN messages p ON p.chat_id=m.chat_id
               AND p.id=m.reply_to_id WHERE m.date>=? AND m.date<? AND m.out=1 AND p.out=0
               AND p.from_id IS NOT NULL AND p.from_id != ? AND p.from_id > 0
               AND p.from_id NOT IN (SELECT id FROM bots) AND m.chat_id NOT IN (SELECT id FROM skip)
               GROUP BY p.from_id ORDER BY 2 DESC LIMIT ?""", (self.me, top))]

        # ---------- реакции
        total_rx = q("""SELECT COALESCE(SUM(rc.count),0), COUNT(DISTINCT m.chat_id || ':' || m.id)
                        FROM reaction_counts rc JOIN messages m ON m.chat_id=rc.chat_id
                        AND m.id=rc.msg_id WHERE m.date>=? AND m.date<? AND m.out=1
                        AND m.chat_id NOT IN (SELECT id FROM skip)""")[0]
        rx_emoji = q("""SELECT rc.reaction, SUM(rc.count) FROM reaction_counts rc JOIN messages m
                        ON m.chat_id=rc.chat_id AND m.id=rc.msg_id WHERE m.date>=? AND m.date<?
                        AND m.out=1 AND m.chat_id NOT IN (SELECT id FROM skip)
                        GROUP BY rc.reaction ORDER BY 2 DESC LIMIT 15""")
        reactors = q("""SELECT r.peer_id, COUNT(*), GROUP_CONCAT(r.reaction, '') FROM reactions r
                        JOIN messages m ON m.chat_id=r.chat_id AND m.id=r.msg_id
                        WHERE m.date>=? AND m.date<? AND m.out=1 AND r.peer_id != ?
                        AND m.chat_id NOT IN (SELECT id FROM skip) AND r.peer_id NOT IN (SELECT id FROM bots)
                        GROUP BY r.peer_id ORDER BY 2 DESC LIMIT ?""", (self.me, top))
        self_rx = q("""SELECT COUNT(*) FROM reactions r JOIN messages m ON m.chat_id=r.chat_id
                       AND m.id=r.msg_id WHERE m.date>=? AND m.date<? AND m.out=1
                       AND r.peer_id=? AND m.chat_id NOT IN (SELECT id FROM skip)""", (self.me,))[0][0]
        best = q("""SELECT chat_id, id, date, text, media, react_total FROM messages
                    WHERE date>=? AND date<? AND out=1 AND react_total > 0 AND chat_id NOT IN (SELECT id FROM skip)
                    ORDER BY react_total DESC, date DESC LIMIT 5""")
        best_msgs = []
        for cid, mid, date, text, med, n in best:
            pills = self.c.execute("SELECT reaction, count FROM reaction_counts WHERE chat_id=? "
                                   "AND msg_id=? ORDER BY count DESC", (cid, mid)).fetchall()
            best_msgs.append(dict(chat=self.name(cid), date=date, text=(text or "")[:400],
                                  media=med, n=n, pills=pills))
        given = q("""SELECT rc.reaction, COUNT(*) FROM reaction_counts rc JOIN messages m
                     ON m.chat_id=rc.chat_id AND m.id=rc.msg_id WHERE m.date>=? AND m.date<?
                     AND m.out=0 AND rc.chosen_order IS NOT NULL AND m.chat_id NOT IN (SELECT id FROM skip)
                     GROUP BY rc.reaction
                     ORDER BY 2 DESC LIMIT 15""")
        given_to = q("""SELECT COALESCE(m.from_id, m.chat_id), COUNT(*) FROM reaction_counts rc
                        JOIN messages m ON m.chat_id=rc.chat_id AND m.id=rc.msg_id
                        WHERE m.date>=? AND m.date<? AND m.out=0 AND rc.chosen_order IS NOT NULL
                        AND m.chat_id NOT IN (SELECT id FROM skip)
                        AND COALESCE(m.from_id, m.chat_id) NOT IN (SELECT id FROM bots)
                        GROUP BY 1 ORDER BY 2 DESC LIMIT ?""", (top,))

        def emo(r):
            return "⭐" if r == "paid" else r

        def fav(concat):
            c = collections.Counter(emo(x) for x in re.findall(r"custom:\d+|paid|.", concat or "")
                                    if x.strip())
            return c.most_common(1)[0][0] if c else None

        D["reactions"] = dict(
            total=total_rx[0], msgs=total_rx[1], self=self_rx,
            emoji=[(emo(r), n) for r, n in rx_emoji],
            reactors=[self.person(pid, n=n, fav=fav(cc)) for pid, n, cc in reactors],
            best=[dict(b, pills=[(emo(r), n) for r, n in b["pills"]]) for b in best_msgs],
            given_total=sum(n for _, n in given), given=[(emo(r), n) for r, n in given],
            given_to=[self.person(pid, n=n) for pid, n in given_to])

        # ---------- звонки
        cs = []
        for r in calls:
            cid, date, action_data = r[0], r[2], r[8]
            try:
                ad = json.loads(action_data or "{}")
            except json.JSONDecodeError:
                ad = {}
            reason = str(ad.get("reason") or "")
            cs.append((cid, date, ad.get("duration") or 0, "Missed" in reason, bool(ad.get("video"))))
        inc = q("""SELECT chat_id, date, action_data FROM messages WHERE action='PhoneCall'
                   AND out=0 AND date>=? AND date<?""")
        for cid, date, action_data in inc:
            try:
                ad = json.loads(action_data or "{}")
            except json.JSONDecodeError:
                ad = {}
            cs.append((cid, date, ad.get("duration") or 0, "Missed" in str(ad.get("reason") or ""),
                       bool(ad.get("video"))))
        by_p, by_n = collections.Counter(), collections.Counter()
        for cid, _, d, missed, _ in cs:
            by_p[cid] += d
            by_n[cid] += 1
        longest_call = max(cs, key=lambda x: x[2]) if cs else None
        D["calls"] = dict(
            n=len(cs), min=round(sum(x[2] for x in cs) / 60), missed=sum(x[3] for x in cs),
            video=sum(x[4] for x in cs),
            top=[self.person(pid, min=round(s / 60), n=by_n[pid]) for pid, s in by_p.most_common(top) if s],
            longest=dict(who=self.name(longest_call[0]), min=round(longest_call[2] / 60),
                         date=longest_call[1]) if longest_call and longest_call[2] else None)

        # ---------- комментарии
        com = collections.Counter()
        for cid, n in q("""SELECT chat_id, COUNT(*) FROM messages WHERE out=1 AND action IS NULL
                           AND date>=? AND date<? GROUP BY chat_id"""):
            if cid in self.discussions:
                com[self.discussions[cid]] += n
        D["comments"] = dict(n=sum(com.values()),
                             top=[self.person(ch, n=n) for ch, n in com.most_common(top)])

        # ---------- сторис
        st = q("SELECT COUNT(*), COALESCE(SUM(views),0), COALESCE(SUM(reactions),0) FROM stories "
               "WHERE date>=? AND date<?")[0]
        viewers = q("""SELECT v.user_id, COUNT(*) FROM story_views v JOIN stories s ON s.id=v.story_id
                       WHERE s.date>=? AND s.date<? AND v.user_id IS NOT NULL
                       GROUP BY v.user_id ORDER BY 2 DESC LIMIT 15""")
        D["stories"] = dict(n=st[0], views=st[1], reactions=st[2],
                            viewers=[self.person(pid, n=n) for pid, n in viewers])

        # ---------- подробности по каждому собеседнику
        ids = [p["id"] for p in D["people"]]
        if ids:
            ph = ",".join("?" * len(ids))
            rx_from = dict(self.c.execute(
                f"""SELECT r.peer_id, COUNT(*) FROM reactions r JOIN messages m ON m.chat_id=r.chat_id
                    AND m.id=r.msg_id WHERE m.date>=? AND m.date<? AND m.out=1 AND r.peer_id IN ({ph})
                    GROUP BY r.peer_id""", (a, b, *ids)).fetchall())
            rx_to = dict(self.c.execute(
                f"""SELECT m.chat_id, COUNT(*) FROM reaction_counts rc JOIN messages m
                    ON m.chat_id=rc.chat_id AND m.id=rc.msg_id WHERE m.date>=? AND m.date<?
                    AND m.out=0 AND rc.chosen_order IS NOT NULL AND m.chat_id IN ({ph})
                    GROUP BY m.chat_id""", (a, b, *ids)).fetchall())
            for p in D["people"]:
                p["rx_from"] = rx_from.get(p["id"], 0)
                p["rx_to"] = rx_to.get(p["id"], 0)
                p["call_min"] = round(by_p.get(p["id"], 0) / 60)
                p["calls"] = by_n.get(p["id"], 0)
        D["main"]["avg_len"] = round(chars / max(1, sum(1 for r in own if r[3])))
        return D


TEMPLATE = r"""<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Итоги года в Telegram</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700&family=Unbounded:wght@600;800&display=swap" rel="stylesheet">
<style>
:root{
  --paper:#f2f3f7; --card:#ffffff; --ink:#15172a; --muted:#5d6075; --line:#e2e4ec; --track:#eceef4;
  --display:"Unbounded", "Golos Text", system-ui, sans-serif;
  --text:"Golos Text", system-ui, -apple-system, "Segoe UI", sans-serif;
  --cobalt:#2f45e8; --mint:#43d9a8; --sun:#ffcd3c; --coral:#ff7466; --sky:#62cbff; --lilac:#bba5ff;
}
@media (prefers-color-scheme: dark){
  :root{ --paper:#11121c; --card:#1a1c2a; --ink:#eef0f8; --muted:#a3a7bd; --line:#2a2d40; --track:#262939; }
}
*{box-sizing:border-box}
html{-webkit-text-size-adjust:100%; scroll-behavior:smooth}
@media (prefers-reduced-motion: reduce){ html{scroll-behavior:auto} }
body{margin:0; background:var(--paper); color:var(--ink); font:16px/1.5 var(--text)}
.wrap{max-width:1140px; margin:0 auto; padding:0 20px}
button{font:inherit; color:inherit}
:focus-visible{outline:3px solid var(--cobalt); outline-offset:2px; border-radius:6px}

/* шапка */
.top{position:sticky; top:0; z-index:10; background:color-mix(in srgb, var(--paper) 88%, transparent);
  backdrop-filter:blur(12px); -webkit-backdrop-filter:blur(12px); border-bottom:1px solid var(--line)}
.top .wrap{display:flex; align-items:center; gap:16px; height:58px}
.brand{font:600 15px var(--display); white-space:nowrap}
.toc{display:flex; gap:2px; overflow-x:auto; scrollbar-width:none; flex:1; min-width:0}
.toc a{color:var(--muted); text-decoration:none; font-size:14px; padding:6px 10px; border-radius:8px; white-space:nowrap}
.toc a:hover{color:var(--ink); background:var(--track)}
.seg{display:flex; background:var(--track); border-radius:12px; padding:3px; flex:none}
.seg button{border:0; background:transparent; padding:6px 12px; border-radius:9px; cursor:pointer; font-size:14px; font-weight:500; color:var(--muted); white-space:nowrap}
.seg button[aria-pressed=true]{background:var(--card); color:var(--ink); box-shadow:0 1px 2px rgba(0,0,0,.12)}

/* обложки разделов */
.band{background:var(--c); color:var(--on, var(--ink)); padding:56px 0 76px}
.band .kicker{font-size:15px; opacity:.8; margin:0 0 10px}
.band h2{font:800 clamp(30px, 4.6vw, 54px)/1.05 var(--display); letter-spacing:-.02em; margin:0 0 18px; max-width:22ch}
.band .lead{font-size:clamp(17px, 1.8vw, 21px); max-width:62ch; margin:0}
.tiles{display:grid; grid-template-columns:repeat(4, minmax(0,1fr)); gap:28px 24px; margin-top:34px}
.tile{border-top:2px solid color-mix(in srgb, currentColor 35%, transparent); padding-top:12px; min-width:0}
.tile .n{font:800 clamp(26px, 3.2vw, 40px)/1.05 var(--display); letter-spacing:-.02em; font-variant-numeric:tabular-nums; overflow-wrap:anywhere}
.tile .n small{font:600 .5em var(--display); letter-spacing:0; margin-left:4px}
.tile .l{font-size:14px; opacity:.85; margin-top:6px}
.delta{display:inline-block; font:600 13px var(--text); padding:2px 8px; border-radius:99px; margin-top:8px;
  background:color-mix(in srgb, currentColor 14%, transparent)}

/* герой */
.hero{--c:var(--cobalt); --on:#fff; padding:64px 0 84px}
.hero .big{font:800 clamp(60px, 17vw, 188px)/.86 var(--display); letter-spacing:-.045em; margin:6px 0 14px;
  font-variant-numeric:tabular-nums; white-space:nowrap}
.hero .big-l{font-size:clamp(18px, 2vw, 24px); font-weight:500}
.traits{display:flex; flex-wrap:wrap; gap:8px; margin-top:22px}
.trait{background:rgba(255,255,255,.14); border-radius:12px; padding:8px 12px; font-size:15px}
.trait b{font-weight:600}

/* карточки */
.grid{display:grid; grid-template-columns:repeat(2, minmax(0,1fr)); gap:20px; margin-top:-44px; position:relative}
.card{background:var(--card); border:1px solid var(--line); border-radius:18px; padding:22px 22px 18px; min-width:0}
.card.span{grid-column:1 / -1}
.card h3{font:600 19px/1.25 var(--text); margin:0}
.card .d{color:var(--muted); font-size:14px; margin:4px 0 16px}
.empty{color:var(--muted); font-size:15px; padding:8px 0}

/* календарь активности */
.cal{--cs:15px; --cal:#2f45e8}
.cal .seg{display:inline-flex; margin-bottom:14px; flex-wrap:wrap}
.cal-sum{display:flex; flex-wrap:wrap; gap:10px 28px; margin:2px 0 16px}
.cal-sum div{min-width:0}
.cal-sum b{display:block; font:800 22px/1.1 var(--display); letter-spacing:-.01em; font-variant-numeric:tabular-nums}
.cal-sum span{color:var(--muted); font-size:13px}
.cal-wrap{overflow-x:auto; padding:2px 2px 8px; scrollbar-width:thin}
.cal-year{display:grid; grid-template-columns:auto auto; justify-content:start; gap:4px 8px; margin-bottom:16px}
.cal-ylab{grid-column:1 / -1; font-weight:600; font-size:14px}
.cal-months{position:relative; height:16px; font-size:11px; color:var(--muted)}
.cal-months span{position:absolute; top:0; white-space:nowrap}
.cal-wd{display:grid; grid-template-rows:repeat(7, var(--cs)); gap:3px; font-size:10px; color:var(--muted); line-height:var(--cs); margin-top:20px}
.cal-grid{display:grid; grid-template-rows:repeat(7, var(--cs)); grid-auto-flow:column; grid-auto-columns:var(--cs); gap:3px; margin-top:4px}
.cal-grid i{display:block; border-radius:3px; background:var(--track); cursor:pointer}
.cal-grid i.l1{background:color-mix(in srgb, var(--cal) 28%, var(--track))}
.cal-grid i.l2{background:color-mix(in srgb, var(--cal) 52%, var(--track))}
.cal-grid i.l3{background:color-mix(in srgb, var(--cal) 76%, var(--track))}
.cal-grid i.l4{background:var(--cal)}
.cal-grid i.pad{visibility:hidden}
.cal-grid i.fut{opacity:.3; cursor:default}
.cal-grid i.sel{outline:2px solid var(--ink); outline-offset:1px}
.cal-grid i:hover{outline:1px solid var(--muted)}
.cal-legend{display:flex; align-items:center; gap:4px; font-size:12px; color:var(--muted)}
.cal-legend i{width:12px; height:12px; border-radius:3px; display:block}
.cal-foot{display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:12px; margin-top:4px}
.cal-top{margin-top:14px}
.cal-top button{border:0; cursor:pointer; font:inherit; font-size:14px}
.cal-top button[aria-pressed=true]{background:var(--ink); color:var(--paper)}
.cal-tip{position:fixed; z-index:30; background:var(--ink); color:var(--paper); font-size:13px; padding:6px 10px; border-radius:8px;
  pointer-events:none; white-space:nowrap; transform:translate(-50%, calc(-100% - 10px)); display:none}
.cal-detail{margin-top:18px; border-top:1px solid var(--line); padding-top:18px}
.cal-dhead{display:flex; flex-wrap:wrap; align-items:baseline; gap:6px 20px; margin-bottom:12px}
.cal-dhead h4{margin:0; font:600 18px var(--text)}
.cal-dhead span{color:var(--muted); font-size:14px}
.m-only{display:none}

/* рейтинги */
.rank{--cols:1fr; font-size:15px}
.rh, .rr{display:grid; grid-template-columns:26px 30px minmax(0,1fr) var(--cols); gap:0 12px; align-items:center}
.rh{font-size:12.5px; color:var(--muted); padding:0 0 8px; border-bottom:1px solid var(--line)}
.rh span{text-align:right} .rh span:nth-child(3){text-align:left}
.rr{padding:8px 0; border-bottom:1px solid var(--line)}
.rr:last-child{border-bottom:0}
.rr .i{color:var(--muted); text-align:right; font-variant-numeric:tabular-nums; font-size:13px}
.nm{min-width:0}
.nm b{display:block; font-weight:500; white-space:nowrap; overflow:hidden; text-overflow:ellipsis}
.nm .sm{display:none; color:var(--muted); font-size:13px}
.bar{height:5px; border-radius:3px; background:var(--track); margin-top:5px; overflow:hidden}
.bar i{display:block; height:100%; border-radius:3px; background:var(--acc)}
.v{text-align:right; font-variant-numeric:tabular-nums; white-space:nowrap}
.v.m{font-weight:600}
.v.dim{color:var(--muted)}
.ava{width:30px; height:30px; border-radius:50%; display:grid; place-items:center; color:#fff; font:600 12px var(--text); flex:none}
img.ava{object-fit:cover; background:var(--track)}
.emo-ic{width:30px; height:30px; display:grid; place-items:center; font-size:22px}

/* графики */
.cols{display:flex; align-items:stretch; gap:4px; height:220px}
.cols > div{flex:1; display:flex; flex-direction:column; align-items:center; min-width:0}
.cols .val{font-size:11.5px; color:var(--muted); font-variant-numeric:tabular-nums; height:16px}
.cols .tr{flex:1; width:100%; display:flex; align-items:flex-end}
.cols .tr i{display:block; width:100%; background:var(--acc); border-radius:6px 6px 2px 2px; min-height:2px}
.cols .tr i.hi{background:var(--ink)}
.cols .lab{font-size:12px; color:var(--muted); margin-top:6px; height:16px}
.cols .who{font-size:11px; color:var(--muted); height:30px; text-align:center; line-height:1.2; overflow:hidden; width:100%; word-break:break-word}
.heat{display:grid; grid-template-columns:26px repeat(24, minmax(0,1fr)); gap:3px}
.heat i{aspect-ratio:1.35; border-radius:3px; background:var(--track)}
.heat .y{font-size:12px; color:var(--muted); display:flex; align-items:center}
.heat .x{font-size:11px; color:var(--muted); grid-column:span 3}
.legend{display:flex; align-items:center; gap:6px; font-size:12px; color:var(--muted); margin-top:12px}
.legend i{width:14px; height:14px; border-radius:3px; display:block}
.facts{display:grid; grid-template-columns:repeat(3, minmax(0,1fr)); gap:18px}
.fact .n{font:800 28px/1.1 var(--display); letter-spacing:-.02em; font-variant-numeric:tabular-nums}
.fact .l{color:var(--muted); font-size:14px; margin-top:4px}
.vs{display:grid; gap:14px}
.vs .row{display:grid; grid-template-columns:120px minmax(0,1fr) 80px; gap:12px; align-items:center; font-size:15px}
.vs .row .bar{height:12px; margin:0; border-radius:6px}
.vs .row .bar i{border-radius:6px}

/* сообщения-цитаты */
.quotes{display:grid; gap:12px}
.q{border-left:3px solid var(--acc); padding:4px 0 4px 14px}
.q p{margin:0; white-space:pre-wrap; word-break:break-word; display:-webkit-box; -webkit-line-clamp:6; -webkit-box-orient:vertical; overflow:hidden}
.q .meta{color:var(--muted); font-size:13px; margin-top:6px}
.chips{display:flex; flex-wrap:wrap; gap:6px; margin-top:8px}
.stk-grid{display:grid; grid-template-columns:repeat(6, minmax(0,1fr)); gap:22px 14px}
.stk-item{position:relative; display:flex; flex-direction:column; align-items:center; gap:6px; min-width:0}
.stk-item.first{grid-column:span 2; grid-row:span 2}
.stk{width:100%; aspect-ratio:1; display:grid; place-items:center}
.stk img, .stk video, .stk svg{width:100% !important; height:100% !important; object-fit:contain}
.stk-e{font-size:min(64px, 12vw); line-height:1}
.stk-item.first .stk-e{font-size:min(140px, 28vw)}
.stk-item .rk{position:absolute; top:0; left:0; font-size:12px; color:var(--muted); font-variant-numeric:tabular-nums}
.stk-item .cnt{font-weight:600; font-variant-numeric:tabular-nums}
.stk-item .cnt small{font-weight:400; color:var(--muted)}
.stk-item.first .cnt{font:800 24px var(--display)}
.tile .stk{width:76px}
.emo-x{display:grid; place-items:center; width:100%; height:100%; font-size:22px; line-height:1}
.emo-in{display:inline-grid; place-items:center; width:1.35em; height:1.35em; vertical-align:-.32em; line-height:1}
.emo-big{display:inline-grid; place-items:center; width:1.15em; height:1.15em; line-height:1}
.emo-x .stk, .emo-in .stk, .tile .emo-big .stk{width:100%; height:100%}
.emo-x .stk-e, .emo-in .stk-e, .emo-big .stk-e{font-size:inherit}
.chip{background:var(--track); border-radius:99px; padding:3px 10px; font-size:14px; font-variant-numeric:tabular-nums}

footer{color:var(--muted); font-size:13px; padding:48px 0 64px; text-align:center}

@media (max-width:860px){
  .cal{--cs:12px}
  .grid{grid-template-columns:minmax(0,1fr)}
  .tiles{grid-template-columns:repeat(2, minmax(0,1fr))}
  .facts{grid-template-columns:repeat(2, minmax(0,1fr))}
  .toc{display:none}
  .top .wrap{justify-content:space-between}
}
@media (max-width:560px){
  .cal{--cs:11px}
  .m-only{display:inline}
  .cal-sum b{font-size:18px}
  .heat i{aspect-ratio:1}
  .wrap{padding:0 16px}
  .card{padding:18px 16px 14px; border-radius:16px}
  .rank .sec{display:none}
  .rank{--cols:var(--cols-m) !important}
  .nm .sm{display:block}
  .cols{gap:2px; height:190px}
  .cols .val{font-size:9px}
  .cols .who{display:none}
  .heat{gap:2px}
  .stk-grid{grid-template-columns:repeat(3, minmax(0,1fr)); gap:16px 10px}
  .vs .row{grid-template-columns:90px minmax(0,1fr) 64px}
  .seg button{padding:6px 9px}
  .brand{display:none}
}
</style>
</head>
<body>
<header class="top"><div class="wrap">
  <div class="brand">Итоги Telegram</div>
  <nav class="toc" id="toc" aria-label="Разделы"></nav>
  <div class="seg" id="periods" role="group" aria-label="Период"></div>
</div></header>
<main id="app"></main>
<footer id="foot"></footer>
<script>
const DATA = __DATA__;
const COLORS = ["#e17076","#eda86c","#a695e7","#4fb35a","#3fb7b9","#4f97d9","#e868a2"];
const MONTHS = ["янв","фев","мар","апр","май","июн","июл","авг","сен","окт","ноя","дек"];
const MONTHS_N = ["январь","февраль","март","апрель","май","июнь","июль","август","сентябрь","октябрь","ноябрь","декабрь"];
const MONTHS_G = ["января","февраля","марта","апреля","мая","июня","июля","августа","сентября","октября","ноября","декабря"];
const WD = ["пн","вт","ср","чт","пт","сб","вс"];
const WD_FULL = ["понедельник","вторник","среда","четверг","пятница","суббота","воскресенье"];
const MEDIA = {voice:"Голосовые",video_note:"Кружочки",sticker:"Стикеры",gif:"Гифки",photo:"Фото",video:"Видео",
  audio:"Аудио",file:"Файлы",poll:"Опросы",dice:"Кубики",geo:"Геопозиции",contact:"Контакты",venue:"Места",game:"Игры"};
const CH = { people:["var(--mint)","#0f9f74"], time:["var(--sun)","#d99a00"], rx:["var(--coral)","#ec4e3d"],
  calls:["var(--sky)","#1b98d8"], groups:["var(--lilac)","#7a5cf0"], style:["var(--mint)","#0f9f74"], rec:["var(--sun)","#d99a00"] };

const fmt = n => (n ?? 0).toLocaleString("ru-RU");
function pl(n, a, b, c){ n = Math.abs(Math.round(n)) % 100; const m = n % 10;
  return (n > 10 && n < 20) ? c : m === 1 ? a : (m >= 2 && m <= 4) ? b : c; }
const W = (n, a, b, c) => `${fmt(n)} ${pl(n, a, b, c)}`;
function dur(sec){ if (sec == null) return "—"; if (sec < 60) return `${sec} с`;
  const m = Math.round(sec / 60); if (m < 60) return `${m} мин`;
  const h = Math.floor(m / 60); return m % 60 ? `${h} ч ${m % 60} мин` : `${h} ч`; }
const fixE = e => e === "❤" ? "❤️" : e;
const hrsT = min => min >= 600 ? `${fmt(Math.round(min / 60))} ч` : hrs(min);
function hrs(min){ if (min < 60) return `${fmt(min)} мин`; const h = Math.floor(min / 60);
  return min % 60 ? `${fmt(h)} ч ${min % 60} мин` : `${fmt(h)} ч`; }
const tzd = iso => new Date(Date.parse(iso) + DATA.tz * 3600e3);
function dateRu(iso, y){ const d = tzd(iso); return `${d.getUTCDate()} ${MONTHS_G[d.getUTCMonth()]}${y ? " " + d.getUTCFullYear() : ""}`; }
const clock = iso => tzd(iso).toISOString().slice(11, 16);

function h(tag, attrs, ...kids){
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})){
    if (v == null || v === false) continue;
    if (k === "class") el.className = v; else if (k === "style") el.style.cssText = v; else el.setAttribute(k, v);
  }
  for (const k of kids.flat(Infinity)) if (k != null && k !== false) el.append(k instanceof Node ? k : String(k));
  return el;
}
function ava(p){
  const name = (p && p.name) || "?";
  const photo = p && p.id != null && DATA.avatars && DATA.avatars[String(p.id)];
  if (photo) return h("img", {class:"ava", src:`data:image/jpeg;base64,${photo}`, alt:"", loading:"lazy"});
  const letters = name.replace(/[^\p{L}\p{N} ]/gu, "").trim().split(/\s+/).slice(0, 2).map(w => w[0]).join("").toUpperCase() || "?";
  return h("div", {class:"ava", style:`background:${COLORS[Math.abs((p && p.id) || name.length) % 7]}`, "aria-hidden":"true"}, letters);
}
/* эмодзи: обычный — символом, кастомный — как в Телеграме (картинка или анимация из пака) */
function emoNode(e, cls){
  if (typeof e === "string" && e.startsWith("custom:")){
    const id = e.slice(7), f = DATA.custom && DATA.custom[id];
    if (f && f.d) return h("span", {class:cls, title:f.alt ? `кастомный ${f.alt}` : "кастомный эмодзи"}, stickerEl({doc:id, alt:f.alt}, DATA.custom));
    return h("span", {class:cls, title:"кастомный эмодзи"}, fixE((f && f.alt) || "✨"));
  }
  return h("span", {class:cls}, fixE(e));
}
const emoIc = e => h("div", {class:"emo-ic", "aria-hidden":"true"}, emoNode(e, "emo-x"));

function delta(cur, prev, label){
  if (!prev || cur == null) return null;
  const d = Math.round((cur - prev) / prev * 100);
  if (!isFinite(d)) return null;
  return h("span", {class:"delta"}, `${d > 0 ? "+" : ""}${d}% к ${label}`);
}
const tile = (n, unit, label, extra) => h("div", {class:"tile"},
  h("div", {class:"n"}, n, unit ? h("small", {}, unit) : null), h("div", {class:"l"}, label), extra || null);

/* рейтинг: cols = [{t:"Заголовок", v:p=>значение, f:форматтер, main:true, sec:true}] */
function rank(list, opt){
  if (!list || !list.length) return h("div", {class:"empty"}, opt.empty || "За этот период данных нет.");
  const cols = opt.cols, main = cols.find(c => c.main) || cols[0];
  const max = Math.max(1, ...list.map(p => main.v(p) || 0));
  const tpl = cols.map(c => c.w || "minmax(64px, auto)").join(" ");
  const tplM = cols.filter(c => !c.sec).map(c => c.w || "minmax(64px, auto)").join(" ");
  const box = h("div", {class:"rank", style:`--cols:${tpl}; --cols-m:${tplM}`});
  box.append(h("div", {class:"rh", "aria-hidden":"true"}, h("span"), h("span"), h("span", {}, opt.head || ""),
    cols.map(c => h("span", {class: c.sec ? "sec" : null}, c.t))));
  list.slice(0, 15).forEach((p, i) => {
    const sm = cols.filter(c => c.sec).map(c => `${c.t.toLowerCase()} ${(c.f || fmt)(c.v(p))}`).join(", ");
    box.append(h("div", {class:"rr"},
      h("span", {class:"i"}, i + 1),
      opt.icon ? opt.icon(p) : ava(p),
      h("div", {class:"nm"}, h("b", {title: opt.name ? opt.name(p) : p.name}, opt.name ? opt.name(p) : p.name),
        opt.sub ? h("div", {class:"sm", style:"display:block"}, opt.sub(p)) : (sm ? h("div", {class:"sm"}, sm) : null),
        h("div", {class:"bar"}, h("i", {style:`width:${Math.max(1, (main.v(p) || 0) / max * 100).toFixed(1)}%`}))),
      cols.map(c => h("span", {class:`v${c.main ? " m" : ""}${c.sec ? " sec" : ""}${c.dim ? " dim" : ""}`}, (c.f || fmt)(c.v(p))))));
  });
  return box;
}
const card = (title, desc, body, span) => h("section", {class:"card" + (span ? " span" : "")},
  h("h3", {}, title), desc ? h("p", {class:"d"}, desc) : null, body);
function chapter(id, key, kicker, title, lead, tiles, cards){
  const [c, acc] = CH[key];
  return h("section", {id, style:`--acc:${acc}`},
    h("div", {class:"band", style:`--c:${c}`}, h("div", {class:"wrap"},
      h("p", {class:"kicker"}, kicker), h("h2", {}, title), lead ? h("p", {class:"lead"}, lead) : null,
      tiles && tiles.length ? h("div", {class:"tiles"}, tiles) : null)),
    h("div", {class:"wrap"}, h("div", {class:"grid"}, cards)));
}
function columns(items, opt){
  const max = Math.max(1, ...items.map(x => x.v));
  const peak = items.reduce((a, x) => x.v > a.v ? x : a, items[0]);
  return h("div", {class:"cols", role:"img", "aria-label": opt.label},
    items.map(x => h("div", {title:`${x.lab}: ${fmt(x.v)}${x.who ? ", чаще всего с " + x.who.name : ""}`},
      h("span", {class:"val"}, opt.noval ? "" : x.v >= 10000 ? Math.round(x.v / 1000) + "k" : x.v >= 1000 ? (x.v / 1000).toFixed(1) + "k" : x.v || ""),
      h("div", {class:"tr"}, h("i", {class: x === peak ? "hi" : null, style:`height:${(x.v / max * 100).toFixed(1)}%`})),
      h("span", {class:"lab"}, x.lab),
      opt.who ? h("span", {class:"who"}, x.who ? x.who.name.split(" ")[0] : "") : null)));
}

const reduceMotion = matchMedia("(prefers-reduced-motion: reduce)").matches;
let lottieWait = null, anims = [];
function loadLottie(){
  if (!lottieWait) lottieWait = new Promise((ok, bad) => {
    const sc = document.createElement("script");
    sc.src = "https://cdnjs.cloudflare.com/ajax/libs/lottie-web/5.12.2/lottie.min.js";
    sc.onload = () => ok(window.lottie); sc.onerror = bad; document.head.append(sc);
  });
  return lottieWait;
}
async function gunzipJSON(b64){
  const bin = Uint8Array.from(atob(b64), c => c.charCodeAt(0));
  const stream = new Blob([bin]).stream().pipeThrough(new DecompressionStream("gzip"));
  return JSON.parse(await new Response(stream).text());
}
/* стикер: webp — картинка, webm — видео, tgs — анимация Lottie; нет файла — его эмодзи */
function stickerEl(s, files){
  const box = h("div", {class:"stk", role:"img", "aria-label": `Стикер ${s.alt || ""}`.trim()});
  const f = s.doc && (files || DATA.sticker_files)[s.doc];
  const fallback = () => box.replaceChildren(h("span", {class:"stk-e", "aria-hidden":"true"}, fixE(s.alt || "🙂")));
  if (!f){ fallback(); return box; }
  if (f.t === "webp") box.append(h("img", {src:`data:image/webp;base64,${f.d}`, alt:"", loading:"lazy"}));
  else if (f.t === "webm"){
    const v = h("video", {src:`data:video/webm;base64,${f.d}`, loop:"", playsinline:"", preload:"auto"});
    v.muted = true; if (!reduceMotion) v.autoplay = true; v.onerror = fallback; box.append(v);
  } else if (f.t === "tgs"){
    fallback();
    Promise.all([loadLottie(), gunzipJSON(f.d)]).then(([lottie, data]) => {
      box.replaceChildren();
      const a = lottie.loadAnimation({container:box, renderer:"svg", loop:true, autoplay:!reduceMotion, animationData:data});
      if (reduceMotion) a.goToAndStop(0, true);
      anims.push(a);
    }).catch(() => {});
  } else fallback();
  return box;
}
function stickerGrid(list, emptyText){
  if (!list || !list.length) return h("div", {class:"empty"}, emptyText);
  return h("div", {class:"stk-grid"}, list.slice(0, 15).map((s, i) => h("div", {class:"stk-item" + (i === 0 ? " first" : "")},
    h("span", {class:"rk"}, i + 1), stickerEl(s),
    h("div", {class:"cnt"}, fmt(s.n), " ", h("small", {}, pl(s.n, "раз", "раза", "раз"))))));
}

/* ——— календарь активности по дням */
const CAL_METRICS = [
  {k:0, t:"Отправлено", f:["сообщение","сообщения","сообщений"], what:"отправлено", c:"#2f45e8"},
  {k:1, t:"Получено в личке", f:["сообщение","сообщения","сообщений"], what:"получено в личке", c:"#0f9f74"},
  {k:3, t:"Реакции тебе", f:["реакция","реакции","реакций"], what:"реакций на твои сообщения", c:"#ec4e3d"},
  {k:2, t:"Звонки", f:["минута","минуты","минут"], what:"минут в звонках", c:"#1b98d8"},
];
const WD_SHORT = ["пн","вт","ср","чт","пт","сб","вс"];
const isoDay = t => new Date(t).toISOString().slice(0, 10);
const todayIso = () => isoDay(Date.now() + DATA.tz * 3600e3);
function dayRu(d, withYear){
  const t = new Date(d + "T00:00:00Z");
  return `${t.getUTCDate()} ${MONTHS_G[t.getUTCMonth()]}${withYear ? " " + t.getUTCFullYear() : ""}, ${WD_SHORT[(t.getUTCDay() + 6) % 7]}`;
}

function calendarCard(Y){
  const DD = DATA.daily;
  if (!DD || !Object.keys(DD.days).length) return null;
  const allYears = [...new Set(Object.keys(DD.days).map(d => +d.slice(0, 4)))].sort((a, b) => a - b);
  const years = Y ? [Y] : allYears;
  const inPeriod = d => years.includes(+d.slice(0, 4));
  let metric = 0, selected = null;

  const root = h("div", {class:"cal"});
  const tabs = h("div", {class:"seg", role:"group", "aria-label":"Что показывать в календаре"});
  const sum = h("div", {class:"cal-sum"});
  const wrap = h("div", {class:"cal-wrap"});
  const legend = h("div", {class:"cal-legend", "aria-hidden":"true"});
  const top = h("div", {class:"chips cal-top", role:"group", "aria-label":"Самые активные дни"});
  const detail = h("div", {class:"cal-detail", "aria-live":"polite"});
  document.querySelectorAll(".cal-tip").forEach(x => x.remove());  // от прошлого периода
  const tip = h("div", {class:"cal-tip", role:"tooltip"});
  document.body.append(tip);
  CAL_METRICS.forEach(m => tabs.append(h("button", {type:"button", "data-m":m.k, "aria-pressed":String(m.k === 0)}, m.t)));
  root.append(tabs, sum, wrap, h("div", {class:"cal-foot"}, legend, h("span", {class:"muted", style:"font-size:13px"}, "Нажми на день, чтобы увидеть, где ты писал")), top, detail);

  const val = d => { const v = DD.days[d]; return v ? v[metric] : 0; };
  const label = (n) => W(n, ...CAL_METRICS.find(x => x.k === metric).f);

  function levels(){
    const nz = Object.keys(DD.days).filter(inPeriod).map(val).filter(v => v > 0).sort((a, b) => a - b);
    if (!nz.length) return () => 0;
    const q = p => nz[Math.min(nz.length - 1, Math.floor(nz.length * p))];
    const t1 = q(.25), t2 = q(.5), t3 = q(.8);
    return v => v <= 0 ? 0 : v <= t1 ? 1 : v <= t2 ? 2 : v <= t3 ? 3 : 4;
  }

  function yearGrid(y, lvl){
    const start = Date.UTC(y, 0, 1), end = Date.UTC(y + 1, 0, 1);
    const offset = (new Date(start).getUTCDay() + 6) % 7, today = todayIso();
    const grid = h("div", {class:"cal-grid"});
    for (let i = 0; i < offset; i++) grid.append(h("i", {class:"pad"}));
    const months = h("div", {class:"cal-months", "aria-hidden":"true"});
    for (let t = start, i = 0; t < end; t += 864e5, i++){
      const d = isoDay(t), v = val(d), col = Math.floor((offset + i) / 7);
      if (d.endsWith("-01")) months.append(h("span", {style:`left:calc(${col} * (var(--cs) + 3px))`}, MONTHS[+d.slice(5, 7) - 1]));
      grid.append(h("i", {"data-d":d, class:`${d > today ? "fut" : "l" + lvl(v)}${d === selected ? " sel" : ""}`}));
    }
    const wd = h("div", {class:"cal-wd", "aria-hidden":"true"}, WD_SHORT.map((w, i) => h("span", {}, i % 2 === 0 ? w : "")));
    return h("div", {class:"cal-year"}, Y ? null : h("div", {class:"cal-ylab"}, y), wd, h("div", {}, months, grid));
  }

  function draw(){
    const m = CAL_METRICS.find(x => x.k === metric);
    root.style.setProperty("--cal", m.c);
    root.style.setProperty("--acc", m.c);
    tabs.querySelectorAll("button").forEach(b => b.setAttribute("aria-pressed", String(+b.dataset.m === metric)));
    const lvl = levels();
    wrap.replaceChildren(...years.map(y => yearGrid(y, lvl)));
    legend.replaceChildren("меньше", ...[0, 1, 2, 3, 4].map(l => h("i", {style: l ? `background:color-mix(in srgb, ${m.c} ${[0, 28, 52, 76, 100][l]}%, var(--track))` : "background:var(--track)"})), "больше");

    const days = Object.keys(DD.days).filter(inPeriod).filter(d => val(d) > 0);
    const total = days.reduce((s, d) => s + val(d), 0);
    const best = days.reduce((a, d) => !a || val(d) > val(a) ? d : a, null);
    const end = Y && Y < new Date().getFullYear() ? `${Y}-12-31` : todayIso();
    let last30 = 0;
    for (let t = Date.parse(end + "T00:00:00Z"), i = 0; i < 30; i++, t -= 864e5) last30 += val(isoDay(t));
    sum.replaceChildren(
      h("div", {}, h("b", {}, fmt(total)), h("span", {}, `${m.what} ${Y ? "за " + Y : "за всё время"}`)),
      h("div", {}, h("b", {}, fmt(days.length)), h("span", {}, pl(days.length, "активный день", "активных дня", "активных дней"))),
      h("div", {}, h("b", {}, fmt(Math.round(total / Math.max(1, days.length)))), h("span", {}, "в среднем за активный день")),
      h("div", {}, h("b", {}, fmt(Math.round(last30 / 30))), h("span", {}, `в день за последние 30 дней${Y && Y < new Date().getFullYear() ? " года" : ""}`)),
      best ? h("div", {}, h("b", {}, fmt(val(best))), h("span", {}, `рекорд — ${dayRu(best, !Y)}`)) : null);

    const topDays = days.sort((a, b) => val(b) - val(a)).slice(0, 10);
    top.replaceChildren(h("span", {class:"muted", style:"font-size:13px; align-self:center"}, "Топ дней:"),
      ...topDays.map(d => h("button", {type:"button", class:"chip", "data-d":d, "aria-pressed":String(d === selected)}, `${dayRu(d, !Y).split(",")[0]} — ${fmt(val(d))}`)));
    if (!selected || !inPeriod(selected)) select(topDays[0] || null, true); else select(selected, true);
  }

  function select(d, quiet){
    selected = d;
    wrap.querySelectorAll("i.sel").forEach(x => x.classList.remove("sel"));
    if (d){ const c = wrap.querySelector(`i[data-d="${d}"]`); if (c) c.classList.add("sel"); }
    top.querySelectorAll("button").forEach(b => b.setAttribute("aria-pressed", String(b.dataset.d === d)));
    showDetail(d);
  }

  function showDetail(d){
    if (!d){ detail.replaceChildren(h("div", {class:"empty"}, "За этот период данных нет.")); return; }
    const v = DD.days[d] || [0, 0, 0, 0];
    const all = (DD.per[d] || []).map(([i, s, r, x, c]) => ({id:DD.chats[i][0], name:DD.chats[i][1], s, r, x, c, t:s + r}));
    const by = {0:p => p.s, 1:p => p.r, 2:p => p.c, 3:p => p.x}[metric];
    const rows = all.filter(p => by(p) > 0).sort((a, b) => by(b) - by(a) || b.t - a.t);
    const col = (t, v, f, k) => ({t, v, f, main:k === metric, sec:k !== metric, dim:k !== metric && k !== -1});
    const m = CAL_METRICS.find(x => x.k === metric);
    detail.replaceChildren(
      h("div", {class:"cal-dhead"}, h("h4", {}, dayRu(d, true)),
        h("span", {}, `отправил ${W(v[0], "сообщение", "сообщения", "сообщений")}`),
        h("span", {}, `получил в личке ${fmt(v[1])}`),
        v[2] ? h("span", {}, `звонки ${hrs(v[2])}`) : null,
        v[3] ? h("span", {}, `реакций тебе ${fmt(v[3])}`) : null),
      metric === 3 ? reactorsOfDay(d) : rank(rows, {head:`Чаты по показателю «${m.t.toLowerCase()}»`, cols:[
        {t:"Сообщений", v:p => p.t, sec:true, dim:true},
        col("Отправил", p => p.s, fmt, 0), col("Получил", p => p.r, fmt, 1),
        col("Реакции", p => p.x, fmt, 3), col("Звонки", p => p.c, x => x ? dur(x) : "—", 2)],
        empty:`В этот день по показателю «${m.t.toLowerCase()}» ничего нет.`}));
  }

  function reactorsOfDay(d){
    const ent = i => ({id:DD.chats[i][0], name:DD.chats[i][1]});
    const list = (DD.rx[d] || []).map(([pi, n, cs, emo]) => {
      const p = ent(pi);
      const where = cs.map(([ci, k]) => {
        const c = ent(ci);
        return `${c.id === p.id ? "в личке" : "в «" + c.name + "»"} — ${fmt(k)}`;
      }).join(", ");
      return {...p, n, where, emo};
    });
    const unknown = DD.rx_unknown[d] || 0;
    const emos = emo => h("span", {}, emo.slice(0, 3).map(([e, k]) => h("span", {title:fmt(k)}, emoNode(e, "emo-in"))));
    return h("div", {},
      h("p", {class:"d", style:"margin-top:0"}, "Кто поставил реакции на твои сообщения, отправленные в этот день, и в каких чатах."),
      rank(list, {head:"Человек", sub:p => h("span", {}, p.where, h("span", {class:"m-only"}, " ", emos(p.emo))), cols:[
        {t:"Реакций", v:p => p.n, main:true},
        {t:"Какие", v:p => p.emo, f:emos, w:"88px", sec:true}],
        empty: unknown ? "Авторов реакций в этот день Telegram не показал." : "В этот день реакций на твои сообщения не было."}),
      unknown ? h("p", {class:"d", style:"margin-top:10px"}, `Ещё ${W(unknown, "реакция", "реакции", "реакций")} — авторов Telegram не показывает (так бывает в больших группах и каналах).`) : null);
  }

  tabs.addEventListener("click", e => {
    const b = e.target.closest("button");
    if (!b) return;
    metric = +b.dataset.m;
    if (selected && !val(selected)) selected = null;  // в этот день по новому показателю пусто — откроем лучший день
    draw();
  });
  top.addEventListener("click", e => { const b = e.target.closest("button[data-d]"); if (b) select(b.dataset.d); });
  wrap.addEventListener("click", e => { const c = e.target.closest("i[data-d]"); if (c && !c.classList.contains("fut")) select(c.dataset.d); });
  wrap.addEventListener("mouseover", e => {
    const c = e.target.closest("i[data-d]");
    if (!c || c.classList.contains("fut")){ tip.style.display = "none"; return; }
    const r = c.getBoundingClientRect(), d = c.dataset.d;
    tip.textContent = `${dayRu(d, true)}: ${label(val(d))}`;
    tip.style.left = `${r.left + r.width / 2}px`; tip.style.top = `${r.top}px`; tip.style.display = "block";
  });
  wrap.addEventListener("mouseleave", () => { tip.style.display = "none"; });
  wrap.addEventListener("scroll", () => { tip.style.display = "none"; });
  window.onscroll = () => { tip.style.display = "none"; };
  draw();
  requestAnimationFrame(() => { wrap.scrollLeft = wrap.scrollWidth; });

  return card(Y ? `Каждый день ${Y} года` : "Каждый день", "Чем ярче клетка, тем больше было в этот день. Шкала считается по твоим же дням, так что видны и тихие, и очень активные периоды.", root, true);
}

function render(key){
  anims.forEach(a => a.destroy()); anims = [];
  const D = DATA.periods[key], M = D.main, Y = D.year;
  const prev = Y ? DATA.periods[String(Y - 1)] : null;
  const PM = prev && prev.main, pLab = Y ? String(Y - 1) : "";
  const periodWord = Y ? `за ${Y} год` : "за всё время";
  document.querySelectorAll("#periods button").forEach(b => b.setAttribute("aria-pressed", String(b.dataset.k === key)));
  const app = document.getElementById("app"); app.replaceChildren();

  /* ——— герой */
  const heat = D.heat, hourTot = Array.from({length:24}, (_, hr) => heat.reduce((s, r) => s + r[hr], 0));
  const sent = M.sent, part = (a, b) => hourTot.slice(a, b).reduce((s, x) => s + x, 0) / Math.max(1, sent);
  const night = part(0, 5), morning = part(6, 11), evening = part(18, 24);
  const chrono = night > .22 ? ["Ночная сова", `${Math.round(night * 100)}% сообщений с полуночи до пяти утра`]
    : morning > .3 ? ["Жаворонок", `${Math.round(morning * 100)}% сообщений с 6 до 11 утра`]
    : evening > .45 ? ["Вечерний собеседник", `${Math.round(evening * 100)}% сообщений после 18:00`]
    : ["Дневной ритм", "пишешь в основном днём"];
  const style = M.avg_len >= 60 ? ["Пишет абзацами", `в среднем ${W(M.avg_len,"символ","символа","символов")} на сообщение`]
    : M.avg_len <= 20 ? ["Пулемётная очередь", `в среднем ${W(M.avg_len,"символ","символа","символов")} на сообщение`]
    : ["Золотая середина", `в среднем ${W(M.avg_len,"символ","символа","символов")} на сообщение`];
  const bigEl = h("div", {class:"big"}, fmt(sent));
  app.append(h("section", {class:"band hero", id:"top"}, h("div", {class:"wrap"},
    h("p", {class:"kicker"}, `${DATA.me_name}, это твой Telegram ${periodWord}`),
    bigEl,
    h("div", {class:"big-l"}, `${pl(sent, "сообщение отправлено", "сообщения отправлено", "сообщений отправлено")}`, " ", delta(sent, PM && PM.sent, pLab)),
    h("div", {class:"traits"},
      [chrono, style].map(([t, d]) => h("div", {class:"trait"}, h("b", {}, t), ` — ${d}`))),
    h("div", {class:"tiles"},
      tile(fmt(M.chars), null, `символов набрано, это примерно ${W(M.pages,"страница","страницы","страниц")} книги`, delta(M.chars, PM && PM.chars, pLab)),
      tile(fmt(M.active_days), `из ${fmt(M.period_days)}`, "дней, когда ты что-то писал"),
      tile(fmt(M.streak), pl(M.streak, "день", "дня", "дней"), "самая длинная серия без перерыва"),
      tile(fmt(M.chats), null, "чатов, в которых ты писал"),
      tile(hrsT(D.calls.min), null, `в звонках, ${W(D.calls.n,"звонок","звонка","звонков")}`, delta(D.calls.min, prev && prev.calls.min, pLab)),
      tile(fmt(D.reactions.total), null, "реакций на твои сообщения", delta(D.reactions.total, prev && prev.reactions.total, pLab)),
      tile(fmt(D.voice_min), "мин", `голосовыми, ${W(D.media.voice || 0,"сообщение","сообщения","сообщений")}`),
      tile(`${fmt(M.edited_pct)}%`, null, "сообщений ты потом редактировал")))));
  countUp(bigEl, sent);

  /* ——— люди */
  const P = D.people, p0 = P[0];
  const ppl = (p) => p.me + p.them;
  app.append(chapter("people", "people", "Люди",
    p0 ? `Главный собеседник — ${p0.name}` : "Личные переписки",
    p0 ? `${W(ppl(p0),"сообщение","сообщения","сообщений")} ${periodWord}: ${fmt(p0.me)} от тебя и ${fmt(p0.them)} в ответ.` : null,
    [tile(fmt(P.length ? P.reduce((s, p) => s + ppl(p), 0) : 0), null, "сообщений в личке с топ-15"),
     tile(dur(D.rt.mine), null, "твоё типичное время ответа в живой переписке"),
     tile(dur(D.rt.theirs), null, "столько обычно ждёшь ответа ты"),
     tile(fmt(D.new_people.length), null, "новых людей в личке")],
    [
      card("Топ-15 собеседников", "Сообщения в личке за период: сколько написал ты, сколько тебе, и общее число.",
        rank(P, {head:"Собеседник", cols:[
          {t:"Всего", v:ppl, main:true}, {t:"Ты", v:p => p.me, sec:true, dim:true}, {t:"Тебе", v:p => p.them, sec:true, dim:true},
          {t:"Твоя доля", v:p => Math.round(p.me / Math.max(1, ppl(p)) * 100), f:x => x + "%", sec:true, dim:true}]}), true),
      card("Скорость ответа", "Медиана времени ответа, когда разговор уже идёт (паузы дольше 6 часов не считаются).",
        rank(P.filter(p => p.my_rt != null || p.their_rt != null), {head:"Собеседник", cols:[
          {t:"Ты отвечаешь", v:p => p.my_rt, f:dur, main:true}, {t:"Тебе отвечают", v:p => p.their_rt, f:dur, sec:true}]})),
      card("Кто пишет первым", "Сколько раз после паузы от 6 часов разговор начинал ты, а сколько раз — собеседник.",
        rank(P, {head:"Собеседник", cols:[
          {t:"Первым ты", v:p => Math.round(p.me_start / Math.max(1, p.me_start + p.them_start) * 100), f:x => x + "%", main:true},
          {t:"Начинал ты", v:p => p.me_start, sec:true, dim:true}, {t:"Начинали тебе", v:p => p.them_start, sec:true, dim:true}]})),
      card("Звонки и реакции с каждым", "Минуты в звонках, реакции от собеседника на твои сообщения и твои — на его.",
        rank(P.filter(p => p.call_min || p.rx_from || p.rx_to), {head:"Собеседник", cols:[
          {t:"Звонки", v:p => p.call_min, f:hrs, main:true}, {t:"Реакции тебе", v:p => p.rx_from, sec:true},
          {t:"Твои реакции", v:p => p.rx_to, sec:true}], empty:"Звонков и реакций в личке за период нет."})),
      card("Ночные собеседники", "Сообщения с полуночи до пяти утра, в обе стороны.",
        rank(D.night_owls, {head:"Собеседник", cols:[{t:"Ночью", v:p => p.n, main:true}]})),
      card("Новые люди", "Те, с кем переписка впервые началась в этот период, и сколько вы успели написать.",
        rank(D.new_people, {head:"Собеседник", cols:[{t:"Сообщений", v:p => p.n, main:true}],
          empty:"Новых переписок в этот период не было."})),
    ]));

  /* ——— время */
  const tl = D.timeline.map(x => ({lab: Y ? MONTHS[x.k - 1] : String(x.k), v:x.v, who:x.who}));
  const pkM = D.timeline.reduce((a, x) => x.v > a.v ? x : a, D.timeline[0]);
  const maxH = Math.max(1, ...heat.flat());
  let pk = [0, 0, 0]; heat.forEach((r, w) => r.forEach((v, hr) => { if (v > pk[0]) pk = [v, w, hr]; }));
  const grid = h("div", {class:"heat", role:"img", "aria-label":"Твои сообщения по дням недели и часам"},
    h("span"), ["00","03","06","09","12","15","18","21"].map(t => h("span", {class:"x"}, t)));
  heat.forEach((row, w) => { grid.append(h("span", {class:"y"}, WD[w]));
    row.forEach((v, hr) => grid.append(h("i", {title:`${WD_FULL[w]}, ${hr}:00–${hr}:59 — ${fmt(v)}`,
      style: v ? `background:color-mix(in srgb, var(--acc) ${Math.round(12 + 88 * Math.sqrt(v / maxH))}%, var(--track))` : null}))); });
  const wdTot = heat.map(r => r.reduce((s, x) => s + x, 0));
  app.append(chapter("time", "time", "Время",
    `Пик — ${["в понедельник","во вторник","в среду","в четверг","в пятницу","в субботу","в воскресенье"][pk[1]]} около ${pk[2]}:00`,
    `Самый активный ${Y ? "месяц — " + MONTHS_N[pkM.k - 1] : "год — " + pkM.k} (${W(pkM.v,"сообщение","сообщения","сообщений")}), самый болтливый день — ${dateRu(M.top_day, !Y)}.`,
    [tile(fmt(M.top_day_n), null, `сообщений ${dateRu(M.top_day, !Y)}, больше всего в «${M.top_day_chat}»`),
     tile(fmt(M.streak), pl(M.streak,"день","дня","дней"), "подряд с сообщениями"),
     tile(`${fmt(M.night_pct)}%`, null, "сообщений с полуночи до пяти утра"),
     tile(fmt(Math.round(sent / Math.max(1, M.active_days))), null, "сообщений в среднем за активный день")],
    [
      calendarCard(Y),
      card(Y ? "По месяцам" : "По годам", `Твои отправленные сообщения. Под столбиками — с кем ты больше всего переписывался в личке в это время.`,
        columns(tl, {label: Y ? "Сообщения по месяцам" : "Сообщения по годам", who:true}), true),
      card("Неделя и часы", "Каждая клетка — час в конкретный день недели. Чем темнее, тем больше ты писал.",
        [grid, h("div", {class:"legend"}, "меньше", [12, 40, 70, 100].map(p => h("i", {style:`background:color-mix(in srgb, var(--acc) ${p}%, var(--track))`})), "больше")], true),
      card("По часам", "Сколько сообщений ты отправил в каждый час суток за период.",
        columns(hourTot.map((v, hr) => ({lab: hr % 3 === 0 ? String(hr) : "", v})), {label:"Сообщения по часам", noval:true})),
      card("По дням недели", "Сумма твоих сообщений по каждому дню недели.",
        columns(wdTot.map((v, w) => ({lab: WD[w], v})), {label:"Сообщения по дням недели"})),
    ]));

  /* ——— реакции */
  const R = D.reactions, rxTot = Math.max(1, R.emoji.reduce((s, x) => s + x[1], 0));
  app.append(chapter("reactions", "rx", "Реакции",
    R.total ? `${W(R.total,"реакция","реакции","реакций")} на твои сообщения` : "Реакции",
    R.total ? `Реакции собрали ${W(R.msgs,"сообщение","сообщения","сообщений")}, то есть ${Math.round(R.msgs / Math.max(1, sent) * 100)}% всего, что ты отправил.${R.self ? ` ${W(R.self,"реакцию","реакции","реакций")} из них ты поставил себе сам.` : ""}` : "За этот период реакций на твои сообщения нет.",
    [tile(fmt(R.total), null, "реакций получено", delta(R.total, prev && prev.reactions.total, pLab)),
     tile(R.emoji[0] ? emoNode(R.emoji[0][0], "emo-big") : "—", null, "самая частая реакция тебе"),
     tile(fmt(R.given_total), null, "реакций поставил ты"),
     tile(R.given[0] ? emoNode(R.given[0][0], "emo-big") : "—", null, "твоя любимая реакция")],
    [
      card("Кто ставит тебе реакции", "Сколько реакций человек поставил на твои сообщения и какую чаще всего. Учитываются реакции, авторов которых показал Telegram.",
        rank(R.reactors, {head:"Человек", cols:[{t:"Реакций", v:p => p.n, main:true}, {t:"Любимая", v:p => p.fav || "—", f:x => x === "—" ? x : emoNode(x, "emo-in"), w:"64px"}]})),
      card("Какие реакции ты получаешь", "Все реакции на твои сообщения по типу, с долей от общего числа.",
        rank(R.emoji.map(([e, n]) => ({name:e, n})), {head:"Реакция", icon:p => emoIc(p.name), name:p => "", cols:[
          {t:"Сколько", v:p => p.n, main:true}, {t:"Доля", v:p => Math.round(p.n / rxTot * 100), f:x => x + "%"}]})),
      card("Самые залайканные сообщения", "Твои сообщения, собравшие больше всего реакций.",
        R.best.length ? h("div", {class:"quotes"}, R.best.map(b => h("div", {class:"q"},
          h("p", {}, b.text || `[${(MEDIA[b.media] || "медиа").toLowerCase()}]`),
          h("div", {class:"meta"}, `«${b.chat}», ${dateRu(b.date, !Y)} в ${clock(b.date)}`),
          h("div", {class:"chips"}, h("span", {class:"chip"}, W(b.n,"реакция","реакции","реакций")), b.pills.map(([e, n]) => h("span", {class:"chip"}, emoNode(e, "emo-in"), " ", fmt(n))))))) : h("div", {class:"empty"}, "Нет данных."), true),
      card("Кому ставишь реакции ты", "Авторы сообщений и каналы, которым ты чаще всего ставил реакции.",
        rank(R.given_to, {head:"Кому", cols:[{t:"Реакций", v:p => p.n, main:true}]})),
      card("Какие реакции ставишь ты", "Твои реакции по типу.",
        rank(R.given.map(([e, n]) => ({name:e, n})), {head:"Реакция", icon:p => emoIc(p.name), name:p => "", cols:[
          {t:"Сколько", v:p => p.n, main:true}, {t:"Доля", v:p => Math.round(p.n / Math.max(1, R.given_total) * 100), f:x => x + "%"}]})),
    ]));

  /* ——— звонки */
  const C = D.calls;
  if (C.n){
    app.append(chapter("calls", "calls", "Звонки",
      `${hrs(C.min)} в звонках`,
      C.longest ? `Самый долгий разговор — ${hrs(C.longest.min)}, ${dateRu(C.longest.date, true)}, собеседник: ${C.longest.who}.` : null,
      [tile(fmt(C.n), null, pl(C.n, "звонок", "звонка", "звонков"), delta(C.n, prev && prev.calls.n, pLab)),
       tile(fmt(Math.round(C.min / Math.max(1, C.n - C.missed))), "мин", "в среднем длится звонок"),
       tile(fmt(C.video), null, "с видео"), tile(fmt(C.missed), null, "пропущенных")],
      [card("С кем больше всего говорил", "Суммарное время звонков и их количество.",
        rank(C.top, {head:"Собеседник", cols:[{t:"Время", v:p => p.min, f:hrs, main:true}, {t:"Звонков", v:p => p.n}]}), true)]));
  }

  /* ——— группы */
  const G = D.groups;
  app.append(chapter("groups", "groups", "Группы и каналы",
    G[0] ? `Твоя главная группа — «${G[0].name}»` : "Группы",
    G[0] ? `${W(G[0].mine,"сообщение","сообщения","сообщений")} от тебя, это ${fmt(G[0].share)}% всей переписки в чате.` : null,
    [tile(fmt(G.reduce((s, g) => s + g.mine, 0)), null, "твоих сообщений в топ-15 групп"),
     tile(fmt(D.comments.n), null, "комментариев под постами каналов"),
     tile(fmt(D.replied_by.reduce((s, p) => s + p.n, 0)), null, "ответов на твои сообщения от топ-15"),
     tile(fmt(D.forwards.reduce((s, p) => s + p.n, 0)), null, "пересланных тобой сообщений из топ-15 источников")],
    [
      card("Топ-15 групп", "Где ты писал больше всего: твои сообщения, всего сообщений в чате за период и твоя доля.",
        rank(G, {head:"Группа", cols:[{t:"Твоих", v:g => g.mine, main:true}, {t:"Всего", v:g => g.total, sec:true, dim:true},
          {t:"Доля", v:g => g.share, f:x => fmt(x) + "%", sec:true, dim:true}]}), true),
      card("Кто чаще отвечает тебе", "Люди, которые чаще всего отвечали на твои сообщения через «Ответить».",
        rank(D.replied_by, {head:"Человек", cols:[{t:"Ответов", v:p => p.n, main:true}]})),
      card("Кому чаще отвечаешь ты", "На чьи сообщения ты чаще всего отвечал через «Ответить».",
        rank(D.you_reply, {head:"Человек", cols:[{t:"Ответов", v:p => p.n, main:true}]})),
      card("Откуда ты пересылаешь", "Каналы и люди, из которых ты чаще всего пересылал сообщения.",
        rank(D.forwards, {head:"Источник", cols:[{t:"Пересылок", v:p => p.n, main:true}]})),
      card("Где ты комментируешь", "Каналы, под постами которых ты оставлял комментарии.",
        rank(D.comments.top, {head:"Канал", cols:[{t:"Комментариев", v:p => p.n, main:true}],
          empty:"Комментариев в этот период нет."})),
    ]));

  /* ——— как ты пишешь */
  const media = Object.entries(D.media).filter(([k]) => MEDIA[k]).map(([k, n]) => ({name:MEDIA[k], n, id:k.length}));
  app.append(chapter("style", "style", "Как ты пишешь",
    D.words[0] ? `Слово года — «${D.words[0][0]}»` : "Твой стиль",
    D.words[0] ? `Ты написал его ${W(D.words[0][1],"раз","раза","раз")}. В среднем в твоём сообщении ${W(M.avg_len,"символ","символа","символов")}.` : null,
    [tile(D.emojis[0] ? emoNode(D.emojis[0][0], "emo-big") : "—", null, D.emojis[0] ? `эмодзи года, ${W(D.emojis[0][1],"раз","раза","раз")}` : "эмодзи года"),
     D.stickers[0] && D.stickers[0].doc && DATA.sticker_files[D.stickers[0].doc]
       ? tile(stickerEl(D.stickers[0]), null, `стикер года: ${W(D.stickers[0].n,"раз","раза","раз")} из ${fmt(D.media.sticker || 0)} отправленных стикеров`)
       : tile(fmt(D.media.sticker || 0), null, "стикеров отправлено"),
     tile(fmt(D.voice_min), "мин", "наговорил голосовыми"),
     tile(fmt(D.circle_min), "мин", "записал кружочками")],
    [
      card("Топ-15 слов", "Самые частые слова в твоих сообщениях (без служебных слов и ссылок).",
        rank(D.words.map(([w, n], i) => ({name:w, n})), {head:"Слово", icon:() => h("span"), cols:[{t:"Раз", v:p => p.n, main:true}]})),
      card("Топ-15 эмодзи", "Эмодзи, которые ты чаще всего ставил в тексте сообщений.",
        rank(D.emojis.map(([e, n]) => ({name:e, n})), {head:"Эмодзи", icon:p => emoIc(p.name), name:() => "", cols:[{t:"Раз", v:p => p.n, main:true}]})),
      card("Твои топ-15 стикеров", `Какие стикеры ты отправлял чаще всего${D.stickers[0] && !D.stickers[0].doc ? " (по их эмодзи — запусти отчёт с --stickers, чтобы увидеть сами стикеры)" : ""}.`,
        stickerGrid(D.stickers, "Стикеров за этот период нет."), true),
      card("Тебе чаще всего присылали", "Самые частые стикеры от собеседников в личке.",
        stickerGrid(D.stickers_in, "В личке тебе не присылали стикеров."), true),
      card("Что ты отправлял кроме текста", "Количество сообщений каждого типа.",
        rank(media, {head:"Тип", icon:() => h("span"), cols:[{t:"Штук", v:p => p.n, main:true}]})),
    ]));

  /* ——— рекорды */
  const recs = [];
  recs.push(h("div", {class:"q"}, h("p", {}, M.first.text || `[${(MEDIA[M.first.media] || "медиа").toLowerCase()}]`),
    h("div", {class:"meta"}, `Первое сообщение ${Y ? "года" : "в базе"}: «${M.first.chat}», ${dateRu(M.first.date, true)} в ${clock(M.first.date)}`)));
  if (M.longest) recs.push(h("div", {class:"q"}, h("p", {}, M.longest.text + (M.longest.len > 600 ? "…" : "")),
    h("div", {class:"meta"}, `Самое длинное: ${W(M.longest.len,"символ","символа","символов")}, «${M.longest.chat}», ${dateRu(M.longest.date, true)}`)));
  const recCards = [card("Первое и самое длинное", null, h("div", {class:"quotes"}, recs), true)];
  if (D.stories.n) recCards.push(card("Сторис", `${W(D.stories.n,"сторис","сторис","сторис")}, ${W(D.stories.views,"просмотр","просмотра","просмотров")} и ${W(D.stories.reactions,"реакция","реакции","реакций")}. Кто смотрел чаще всех:`,
    rank(D.stories.viewers, {head:"Зритель", cols:[{t:"Сторис", v:p => p.n, main:true}]}), true));
  app.append(chapter("records", "rec", "Напоследок", "Рекорды", `Самый болтливый день — ${dateRu(M.top_day, true)}: ${W(M.top_day_n,"сообщение","сообщения","сообщений")}.`, null, recCards));

  document.getElementById("foot").textContent = `Собрано локально из tg.db ${DATA.generated}. Часовой пояс: UTC${DATA.tz >= 0 ? "+" : ""}${DATA.tz}.`;
}

function countUp(el, target){
  if (window.__counted || matchMedia("(prefers-reduced-motion: reduce)").matches){ el.textContent = fmt(target); return; }
  window.__counted = true;
  const t0 = performance.now(), T = 1100;
  const step = t => { const k = Math.min(1, (t - t0) / T), e = 1 - Math.pow(1 - k, 3);
    el.textContent = fmt(Math.round(target * e)); if (k < 1) requestAnimationFrame(step); };
  requestAnimationFrame(step);
}

const seg = document.getElementById("periods");
for (const k of DATA.order) seg.append(h("button", {type:"button", "data-k":k, "aria-pressed":"false"}, k === "all" ? "Всё время" : k));
seg.addEventListener("click", e => { const b = e.target.closest("button"); if (b){ render(b.dataset.k); window.scrollTo({top:0}); } });
const toc = document.getElementById("toc");
[["people","Люди"],["time","Время"],["reactions","Реакции"],["calls","Звонки"],["groups","Группы"],["style","Стиль"],["records","Рекорды"]]
  .forEach(([id, t]) => toc.append(h("a", {href:"#" + id}, t)));
render(DATA.order[0]);
</script>
</body>
</html>
"""


EXT = {"image/webp": "webp", "application/x-tgsticker": "tgs", "video/webm": "webm"}


def sticker_path(folder, st):
    return os.path.join(folder, f"{st['doc']}.{EXT.get(st.get('mime'), 'webp')}")


def collect_ids(periods):
    """Все люди и чаты, которые показываются в отчёте, — им нужны аватарки."""
    ids = set()

    def walk(x):
        if isinstance(x, dict):
            if isinstance(x.get("id"), int) and "name" in x:
                ids.add(x["id"])
            for v in x.values():
                walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)
    walk(list(periods.values()))
    return ids


def collect_custom(periods):
    """id всех кастомных эмодзи и реакций, которые показываются в отчёте."""
    ids = set()

    def walk(x):
        if isinstance(x, str):
            if x.startswith("custom:"):
                ids.add(x[7:])
        elif isinstance(x, dict):
            for v in x.values():
                walk(v)
        elif isinstance(x, (list, tuple)):
            for v in x:
                walk(v)
    walk(list(periods.values()))
    return ids


def custom_alts(folder):
    try:
        with open(os.path.join(folder, "alts.json"), encoding="utf-8") as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return {}


def embed_custom(ids, folder):
    alts, out = custom_alts(folder), {}
    for i in ids:
        entry = {"alt": alts.get(i)}
        for ext in ("webp", "tgs", "webm"):
            path = os.path.join(folder, f"{i}.{ext}")
            if os.path.exists(path):
                with open(path, "rb") as f:
                    entry.update(t=ext, d=base64.b64encode(f.read()).decode())
                break
        out[i] = entry
    return out


def avatar_file(folder, pid, ext):
    return os.path.join(folder, f"{pid}.{ext}")


def embed_avatars(ids, folder):
    out = {}
    for pid in ids:
        path = avatar_file(folder, pid, "jpg")
        if os.path.exists(path):
            with open(path, "rb") as f:
                out[str(pid)] = base64.b64encode(f.read()).decode()
    return out


async def download_media(stickers, people, args, customs=()):
    try:
        from telethon import TelegramClient
        from telethon import errors as TT_errors
    except ImportError:
        sys.exit("Для --media нужен telethon: pip install telethon")
    os.makedirs(args.stickers_dir, exist_ok=True)
    os.makedirs(args.avatars_dir, exist_ok=True)
    todo = [st for st in stickers if not os.path.exists(sticker_path(args.stickers_dir, st))]
    faces = [pid for pid in people if not os.path.exists(avatar_file(args.avatars_dir, pid, "jpg"))
             and not os.path.exists(avatar_file(args.avatars_dir, pid, "none"))]
    os.makedirs(args.custom_dir, exist_ok=True)
    cust = [i for i in customs if not any(os.path.exists(os.path.join(args.custom_dir, f"{i}.{e}"))
                                          for e in ("webp", "tgs", "webm", "none"))]
    if not todo and not faces and not cust:
        return
    from .paths import api_credentials
    api_id, api_hash = api_credentials()
    client = TelegramClient(args.session, api_id, api_hash, flood_sleep_threshold=600,
                            device_model="tg-recap", app_version="tg-recap")
    await client.start()
    ok = 0
    try:
        for i, st in enumerate(todo, 1):
            path = sticker_path(args.stickers_dir, st)
            try:
                ent = await client.get_input_entity(st["chat"])
                msg = await client.get_messages(ent, ids=st["msg"])  # свежая ссылка на файл
                if msg and msg.media:
                    await client.download_media(msg, file=path)
                    ok += os.path.exists(path)
            except Exception as e:
                print(f"  стикер {st['doc']}: не скачался ({type(e).__name__})")
            print(f"\rСтикеры: {i}/{len(todo)}", end="", flush=True)
        if todo:
            print(f"\nСкачано стикеров: {ok} из {len(todo)}")
        from telethon.tl import types as TT
        db = sqlite3.connect(f"file:{args.db}?mode=ro", uri=True)

        async def via_message(pid):
            """Человека из большой группы Telegram отдаёт только со ссылкой на его сообщение."""
            for cid, mid in db.execute("SELECT chat_id, id FROM messages WHERE from_id=? AND chat_id<0 "
                                       "ORDER BY date DESC LIMIT 3", (pid,)):
                try:
                    chat = await client.get_input_entity(cid)
                    return TT.InputPeerUserFromMessage(peer=chat, msg_id=mid, user_id=pid)
                except Exception:
                    continue
            return None

        got, skipped = 0, 0
        for i, pid in enumerate(faces, 1):
            path = avatar_file(args.avatars_dir, pid, "jpg")
            try:
                try:
                    ent = await client.get_input_entity(pid)
                except ValueError:
                    ent = await via_message(pid) if pid > 0 else None
                if ent is None:  # ни переписки, ни сообщений в общих группах — фото не получить
                    skipped += 1
                else:
                    res = await client.download_profile_photo(ent, file=path, download_big=False)
                    if res:
                        got += 1
                    else:  # фото нет — запомним, чтобы не спрашивать снова
                        open(avatar_file(args.avatars_dir, pid, "none"), "w").close()
            except (TT_errors.ChannelPrivateError, TT_errors.UserIdInvalidError, ValueError):
                open(avatar_file(args.avatars_dir, pid, "none"), "w").close()
                skipped += 1
            except Exception as e:
                print(f"\n  аватарка {pid}: не скачалась ({type(e).__name__})")
            print(f"\rАватарки: {i}/{len(faces)}", end="", flush=True)
        db.close()
        if faces:
            print(f"\nСкачано аватарок: {got} из {len(faces)}"
                  + (f"; ещё {skipped} Telegram не отдаёт (закрытые каналы и люди без общих сообщений)" if skipped else ""))
        if cust:
            from telethon import functions
            from telethon.tl import types as TT
            alts, got = custom_alts(args.custom_dir), 0
            for k in range(0, len(cust), 200):
                chunk = cust[k:k + 200]
                try:
                    docs = await client(functions.messages.GetCustomEmojiDocumentsRequest(
                        document_id=[int(x) for x in chunk]))
                except Exception as e:
                    print(f"  кастомные эмодзи: не получилось ({type(e).__name__})")
                    continue
                for doc in docs:
                    did = str(doc.id)
                    for a in doc.attributes:
                        if isinstance(a, TT.DocumentAttributeCustomEmoji):
                            alts[did] = a.alt
                    path = os.path.join(args.custom_dir, f"{did}.{EXT.get(doc.mime_type, 'webp')}")
                    try:
                        await client.download_media(doc, file=path)
                        got += os.path.exists(path)
                    except Exception as e:
                        print(f"  эмодзи {did}: не скачался ({type(e).__name__})")
                for did in set(chunk) - {str(d.id) for d in docs}:
                    open(os.path.join(args.custom_dir, f"{did}.none"), "w").close()
                print(f"\rКастомные эмодзи: {min(k + 200, len(cust))}/{len(cust)}", end="", flush=True)
            with open(os.path.join(args.custom_dir, "alts.json"), "w", encoding="utf-8") as f:
                json.dump(alts, f, ensure_ascii=False)
            print(f"\nСкачано кастомных эмодзи: {got} из {len(cust)}")
    finally:
        await client.disconnect()


def embed_stickers(need, folder):
    files = {}
    for doc, st in need.items():
        path = sticker_path(folder, st)
        if os.path.exists(path):
            with open(path, "rb") as f:
                files[doc] = {"t": path.rsplit(".", 1)[1], "d": base64.b64encode(f.read()).decode()}
    return files


def build(args):
    """Считает отчёт и пишет args.out. args: db, out, tz, top, media, stickers_dir, avatars_dir,
    custom_dir, session, with_bots, with_saved."""
    R = Report(args.db, args.tz, args.top, args.with_bots, args.with_saved)
    periods = {}
    for y in reversed(R.years()):
        print(f"Считаю {y}…")
        d = R.compute(y)
        if d:
            periods[str(y)] = d
    print("Считаю всё время…")
    d = R.compute(None)
    if d:
        periods["all"] = d
    if not periods:
        raise SystemExit("В базе пока нет твоих сообщений — сначала нужна выгрузка.")
    need = {}
    for d in periods.values():
        for st in d["stickers"] + d["stickers_in"]:
            if st.get("doc"):
                need.setdefault(st["doc"], st)
    print("Считаю календарь активности…")
    daily = R.daily()
    people = {R.me} | collect_ids(periods) | {pid for pid, _ in daily["chats"]}
    customs = collect_custom({"periods": periods, "rx": daily["rx"]})
    if args.media and os.path.exists(args.session + ".session"):
        try:
            asyncio.run(download_media(list(need.values()), people, args, customs))
        except (Exception, EOFError) as e:  # без стикеров и аватарок отчёт всё равно нужен
            print(f"Стикеры и аватарки не докачались ({type(e).__name__}: {e}), собираю отчёт без них.")
    files = embed_stickers(need, args.stickers_dir)
    avatars = embed_avatars(people, args.avatars_dir)
    custom = embed_custom(customs, args.custom_dir)
    data = dict(periods=periods, order=list(periods), me_id=R.me, me_name=R.me_name, tz=args.tz, daily=daily,
                sticker_files=files, avatars=avatars, custom=custom, generated=dt.datetime.now().strftime("%d.%m.%Y %H:%M"))
    blob = json.dumps(data, ensure_ascii=False, default=str).replace("</", "<\\/")
    with open(args.out, "w", encoding="utf-8") as f:
        f.write(TEMPLATE.replace("__DATA__", blob))
    return args.out
