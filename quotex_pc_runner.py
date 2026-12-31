"""Runs the Quotex signal engine on this PC and feeds the web page.

Signals only. It never places a trade.

How to use
----------
1. Put this file and quotex_signals.py in the same folder.
2. Create quotex_pc_config.json next to them:

   {
     "email": "your-quotex-email",
     "password": "your-quotex-password",
     "push_url": "https://m15-sniper-web.onrender.com/api/quotex/ingest",
     "push_token": "the token from Render"
   }

3. Install the two packages once:  pip install pyquotex requests
4. Run:  python quotex_pc_runner.py

Keep the window open. Signals appear on the page and, when the Telegram
token is set on the server, in the Telegram channel too.

The config file holds your broker login, so keep it to yourself and never
upload it anywhere.
"""

import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(HERE, "quotex_pc_config.json")


def load_config():
    config = {}
    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH, "r", encoding="utf-8") as fh:
                config = json.load(fh)
        except Exception as exc:
            print("Could not read %s: %s" % (CONFIG_PATH, exc))
    for key, env_name in (
        ("email", "QUOTEX_EMAIL"),
        ("password", "QUOTEX_PASSWORD"),
        ("push_url", "QUOTEX_PUSH_URL"),
        ("push_token", "QUOTEX_PUSH_TOKEN"),
    ):
        if os.environ.get(env_name):
            config[key] = os.environ[env_name]
    return config


def main():
    config = load_config()
    missing = [k for k in ("email", "password", "push_url", "push_token") if not config.get(k)]
    if missing:
        print("=" * 60)
        print("Missing settings: %s" % ", ".join(missing))
        print("Fill them in: %s" % CONFIG_PATH)
        print("=" * 60)
        time.sleep(15)
        return 1

    try:
        import quotex_signals as qs
    except Exception as exc:
        print("quotex_signals.py must sit next to this file (%s)" % exc)
        time.sleep(15)
        return 1

    engine_config = qs.load_config()
    engine_config.update({
        "email": config["email"],
        "password": config["password"],
        "push_url": config["push_url"],
        "push_token": config["push_token"],
        "enabled": True,
    })
    if config.get("telegram_token"):
        engine_config["telegram_token"] = config["telegram_token"]
        engine_config["telegram_chat_id"] = config.get("telegram_chat_id", "-1005898344796")

    bot = qs.QuotexSignalBot(engine_config)
    started = bot.start()
    print("=" * 60)
    print("Quotex signal engine starting on this PC")
    print("Signals go to: %s" % config["push_url"])
    print("Started: %s" % started)
    print("Keep this window open. Press Ctrl+C to stop.")
    print("=" * 60)

    last_line = ""
    try:
        while True:
            time.sleep(20)
            snap = bot.snapshot()
            status = snap.get("status", {})
            line = "state=%s connected=%s cycles=%s signals=%s pushed=%s %s" % (
                status.get("state"),
                status.get("connected"),
                status.get("cycles"),
                status.get("signals_total"),
                status.get("push_ok"),
                ("error: " + str(status.get("last_error"))[:90]) if status.get("last_error") else "",
            )
            if line != last_line:
                print("[%s] %s" % (time.strftime("%H:%M:%S"), line))
                last_line = line
    except KeyboardInterrupt:
        print("Stopping...")
        bot.stop()
        time.sleep(2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
