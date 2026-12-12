"""Вшивает ключи Telegram API в сборку из переменных окружения (секреты GitHub Actions).
Файл tgrecap/_credentials.py в git не попадает. Без секретов программа спросит ключи сама."""
import os
import sys

sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # консоль Windows-раннера — cp1252

api_id, api_hash = os.environ.get("TG_API_ID", "").strip(), os.environ.get("TG_API_HASH", "").strip()
if api_id and api_hash:
    with open(os.path.join("tgrecap", "_credentials.py"), "w", encoding="utf-8") as f:
        f.write(f"API_ID = {int(api_id)}\nAPI_HASH = {api_hash!r}\n")
    print("Ключи API вшиты в сборку.")
else:
    print("Секретов TG_API_ID/TG_API_HASH нет: сборка будет спрашивать ключи у пользователя.")
