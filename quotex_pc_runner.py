"""Runs the Quotex signal engine on this PC and feeds the web page.

Signals only. It never places a trade and never touches your account balance.

Quick start on Windows:
  1. Double-click quotex_pc_runner.bat  (it installs what is needed)
  2. It creates quotex_pc_config.json and opens it for you
  3. Fill in the four values, save, then double-click the .bat again

Keep the window open. Signals appear on the page, and in your Telegram
channel when the server has the Telegram token.

quotex_pc_config.json holds your broker login. Keep it to yourself and
never upload it anywhere.
"""

import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(HERE, "quotex_pc_config.json")

TEMPLATE = {
    "email": "",
    "password": "",
    "push_url": "https://m15-sniper-web.onrender.com/api/quotex/ingest",
    "push_token": "",
}


def ensure_config():
    """Creates the config file with empty fields the first time."""
    if os.path.exists(CONFIG_PATH):
        return False
    with open(CONFIG_PATH, "w", encoding="utf-8") as fh:
        json.dump(TEMPLATE, fh, indent=2)
    return True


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


def ask_for_login_code(message=""):
    """Asks for the code Quotex emails on a new login."""
    print("")
    print("=" * 64)
    print("Quotex sent a login code to the email of the account.")
    print("Open the inbox, copy the code, and type it below.")
    print("The code expires quickly, so type it straight away.")
    if message:
        print("")
        print("Quotex says: %s" % str(message)[:160])
    print("=" * 64)
    try:
        code = input("Login code: ").strip()
    except (EOFError, KeyboardInterrupt):
        code = ""
    if code:
        print("Code received, signing in...")
    else:
        print("No code entered.")
    return code or None


def pause(seconds=25):
    try:
        time.sleep(seconds)
    except KeyboardInterrupt:
        pass


def main():
    if ensure_config():
        print("=" * 64)
        print("First run: I created the settings file next to this script.")
        print("")
        print("  %s" % CONFIG_PATH)
        print("")
        print("Open it, fill in your Quotex email and password, paste the")
        print("ingest token, save it, then run this again.")
        print("=" * 64)
        try:
            if os.name == "nt":
                os.startfile(CONFIG_PATH)  # noqa: S606 - opens Notepad for the user
        except Exception:
            pass
        pause(30)
        return 0

    config = load_config()
    missing = [k for k in ("email", "password", "push_url", "push_token") if not config.get(k)]
    if missing:
        print("Still empty in quotex_pc_config.json: %s" % ", ".join(missing))
        print("File: %s" % CONFIG_PATH)
        pause(30)
        return 1

    try:
        import quotex_signals as qs
    except Exception as exc:
        print("quotex_signals.py must sit next to this file (%s)" % exc)
        pause(30)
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
    bot.otp_provider = ask_for_login_code
    started = bot.start()
    print("=" * 64)
    print("Quotex signals running on this PC")
    print("Sending to : %s" % config["push_url"])
    print("Started    : %s" % started)
    print("Leave this window open. Press Ctrl+C to stop.")
    print("=" * 64)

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
                ("error: " + str(status.get("last_error"))[:100]) if status.get("last_error") else "",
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
