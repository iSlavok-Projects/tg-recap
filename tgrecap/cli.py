"""tg-recap: выгрузить свой Telegram и собрать итоги года. Запуск без аргументов — меню."""
import argparse
import os
import sys
import webbrowser
from types import SimpleNamespace

from . import __version__, paths

BANNER = f"tg-recap {__version__} — итоги Telegram, которые собираются у тебя на компьютере"

MENU = """
Что делаем?
  1 — выгрузить всё и собрать отчёт (первый раз долго, иногда часы; потом — минуты)
  2 — быстро: личка и твои сообщения, без чужих сообщений в группах и каналах
  3 — только пересобрать отчёт из того, что уже скачано
  4 — выйти из аккаунта Telegram на этом компьютере
"""


def frozen():
    return getattr(sys, "frozen", False)


def ask(prompt, default=""):
    try:
        return input(prompt).strip() or default
    except EOFError:
        return default


def sync(args, quick):
    from . import parse
    parse.setup_logging(paths.path("tg-recap.log"), args.verbose)
    ns = SimpleNamespace(
        db=paths.path("tg.db"), session=paths.path("telegram"),
        phases=parse.QUICK_PHASES if quick else parse.ALL_PHASES,
        workers=args.workers, wait=args.wait, no_takeout=args.no_takeout,
        recent_days=args.recent_days, channel_years=args.channel_years, thread_cap=3000,
        comment_posts=args.comment_posts, refresh_days=args.refresh_days)
    return parse.run_sync(ns)


def report(args):
    from . import report as rep
    if not os.path.exists(paths.path("tg.db")):
        print("Пока нечего показывать: сначала нужна выгрузка.")
        return None
    out = os.path.abspath(args.out or paths.path("wrapped.html"))
    ns = SimpleNamespace(
        db=paths.path("tg.db"), out=out, tz=args.tz, top=15, media=not args.no_media,
        stickers_dir=paths.path("stickers"), avatars_dir=paths.path("avatars"),
        custom_dir=paths.path("custom_emoji"), session=paths.path("telegram"),
        with_bots=args.with_bots, with_saved=args.with_saved)
    print("\nСобираю отчёт…")
    try:
        rep.build(ns)
    except KeyboardInterrupt:
        print("\nСборка отчёта остановлена.")
        return None
    except SystemExit as e:
        print(e)
        return None
    print(f"Готово: {out}")
    if not args.no_open:
        webbrowser.open("file://" + out.replace(os.sep, "/") if os.name != "nt" else out)
    return out


def logout():
    from . import parse
    session = paths.path("telegram")
    if not os.path.exists(session + ".session"):
        print("На этом компьютере вход в Telegram не выполнен.")
        return
    try:
        parse.logout(session)
    except Exception as e:
        print(f"Не удалось завершить сеанс на сервере ({type(e).__name__}); удаляю его локально.")
    try:
        os.remove(session + ".session")
    except OSError:
        pass
    print("Вышел из аккаунта. Выгруженные данные остались в папке программы.")


def main(argv=None):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except AttributeError:
        pass
    p = argparse.ArgumentParser(prog="tg-recap", description=BANNER)
    p.add_argument("command", nargs="?", choices=["run", "quick", "report", "logout"],
                   help="run — выгрузить всё и собрать отчёт, quick — быстрая выгрузка и отчёт, "
                        "report — только отчёт, logout — выйти из Telegram. Без команды — меню.")
    p.add_argument("--data-dir", help="где хранить сессию, базу и отчёт")
    p.add_argument("--out", help="куда сохранить отчёт (по умолчанию в папку программы)")
    p.add_argument("--no-open", action="store_true", help="не открывать отчёт в браузере")
    p.add_argument("--no-media", action="store_true", help="не качать стикеры, аватарки и эмодзи")
    p.add_argument("--logout", action="store_true", help="выйти из Telegram после работы")
    p.add_argument("--tz", type=float, default=3, help="часовой пояс отчёта, часы от UTC (по умолчанию 3)")
    p.add_argument("--with-bots", action="store_true", help="учитывать переписку с ботами")
    p.add_argument("--with-saved", action="store_true", help="учитывать «Избранное»")
    p.add_argument("--workers", type=int, default=3, help="сколько чатов качать параллельно")
    p.add_argument("--wait", type=float, default=1.0, help="пауза между запросами, сек")
    p.add_argument("--no-takeout", action="store_true", help="не включать режим экспорта Telegram")
    p.add_argument("--recent-days", type=int, default=365)
    p.add_argument("--channel-years", type=int, default=5)
    p.add_argument("--comment-posts", type=int, default=500,
                   help="сколько последних постов канала просматривать в поиске твоих комментариев")
    p.add_argument("--refresh-days", type=int, default=14,
                   help="за сколько дней обновлять реакции на твои сообщения")
    p.add_argument("-v", "--verbose", action="store_true")
    p.add_argument("--version", action="version", version=__version__)
    args = p.parse_args(argv)

    ddir = paths.set_data_dir(args.data_dir)
    print(BANNER)
    print(f"Данные хранятся тут: {ddir}")

    command = args.command
    if command is None:
        if sys.stdin and sys.stdin.isatty():
            print(MENU)
            command = {"1": "run", "2": "quick", "3": "report", "4": "logout"}.get(ask("Выбери [1]: ", "1"), "run")
        else:
            command = "run"

    if command == "logout":
        logout()
    else:
        if command in ("run", "quick"):
            print("\nВыгрузка идёт у тебя на компьютере, данные никуда не отправляются. "
                  "Её можно прервать (Ctrl+C) — отчёт соберётся по тому, что успело скачаться, "
                  "а в следующий раз выгрузка продолжится.\n")
            sync(args, quick=command == "quick")
        report(args)
        if args.logout:
            logout()

    if frozen() and os.name == "nt":
        ask("\nНажми Enter, чтобы закрыть окно.")


if __name__ == "__main__":
    main()
