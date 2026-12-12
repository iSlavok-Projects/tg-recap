"""Где лежат данные пользователя и откуда берутся ключи Telegram API."""
import json
import os
import sys

APP = "tg-recap"
_data_dir = None


def default_data_dir():
    if sys.platform == "darwin":
        return os.path.expanduser(f"~/Library/Application Support/{APP}")
    if os.name == "nt":
        return os.path.join(os.environ.get("APPDATA") or os.path.expanduser("~"), APP)
    base = os.environ.get("XDG_DATA_HOME") or os.path.expanduser("~/.local/share")
    return os.path.join(base, APP)


def set_data_dir(path=None):
    global _data_dir
    _data_dir = os.path.abspath(os.path.expanduser(path or default_data_dir()))
    os.makedirs(_data_dir, exist_ok=True)
    return _data_dir


def data_dir():
    return _data_dir or set_data_dir()


def path(*parts):
    return os.path.join(data_dir(), *parts)


def _config():
    try:
        with open(path("config.json"), encoding="utf-8") as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return {}


def _save_config(cfg):
    p = path("config.json")
    with open(p, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)
    try:
        os.chmod(p, 0o600)
    except OSError:
        pass


def api_credentials():
    """Ключи приложения: вшитые при сборке → переменные окружения → config.json → спросить."""
    try:
        from ._credentials import API_ID, API_HASH  # создаётся при сборке, в git не попадает
        if API_ID and API_HASH:
            return int(API_ID), API_HASH
    except ImportError:
        pass
    if os.environ.get("TG_API_ID") and os.environ.get("TG_API_HASH"):
        return int(os.environ["TG_API_ID"]), os.environ["TG_API_HASH"]
    cfg = _config()
    if cfg.get("api_id") and cfg.get("api_hash"):
        return int(cfg["api_id"]), cfg["api_hash"]
    print("\nНужны ключи Telegram API. Их можно бесплатно получить за минуту:\n"
          "  1) зайди на https://my.telegram.org и войди по номеру телефона\n"
          "  2) открой «API development tools» и создай приложение (название любое)\n"
          "  3) скопируй сюда App api_id и App api_hash\n")
    if not (sys.stdin and sys.stdin.isatty()):
        raise SystemExit("Нет ключей Telegram API: задай TG_API_ID и TG_API_HASH или запусти программу в терминале.")
    while True:
        api_id = input("api_id: ").strip()
        if api_id.isdigit():
            break
        print("api_id — это число.")
    api_hash = input("api_hash: ").strip()
    cfg.update(api_id=int(api_id), api_hash=api_hash)
    _save_config(cfg)
    print(f"Сохранил в {path('config.json')}, больше спрашивать не буду.\n")
    return int(api_id), api_hash
