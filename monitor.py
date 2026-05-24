#!/usr/bin/env python3
"""
Real-Time Website Monitor & Downtime Alerter
Pings URLs at set intervals and sends alerts via Email, Telegram, or Discord.
"""
#Rish

import asyncio
import json
import logging
import smtplib
import time
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from typing import Optional

import aiohttp
import yaml

# ── Logging ──────────────────────────────────────────────────────────────────
LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(LOG_DIR / "monitor.log"),
    ],
)
log = logging.getLogger("monitor")


# ── Config loader ─────────────────────────────────────────────────────────────
def load_config(path: str = "config/config.yaml") -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


# ── Status tracking ───────────────────────────────────────────────────────────
site_state: dict[str, dict] = {}   # tracks up/down state per URL
history_file = LOG_DIR / "history.json"


def load_history() -> list:
    if history_file.exists():
        return json.loads(history_file.read_text())
    return []


def save_event(event: dict):
    history = load_history()
    history.append(event)
    history = history[-500:]          # keep last 500 events
    history_file.write_text(json.dumps(history, indent=2))


# ── HTTP check ────────────────────────────────────────────────────────────────
async def check_url(session: aiohttp.ClientSession, site: dict) -> dict:
    url     = site["url"]
    timeout = site.get("timeout", 10)
    name    = site.get("name", url)

    start = time.monotonic()
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=timeout),
                               allow_redirects=True, ssl=False) as resp:
            latency = round((time.monotonic() - start) * 1000)
            status  = resp.status
            ok      = status < 400

            return {
                "name": name, "url": url, "status": status,
                "latency_ms": latency, "ok": ok,
                "error": None if ok else f"HTTP {status}",
                "ts": datetime.utcnow().isoformat(),
            }
    except asyncio.TimeoutError:
        return {"name": name, "url": url, "status": None,
                "latency_ms": None, "ok": False,
                "error": f"Timeout after {timeout}s",
                "ts": datetime.utcnow().isoformat()}
    except Exception as e:
        return {"name": name, "url": url, "status": None,
                "latency_ms": None, "ok": False,
                "error": str(e),
                "ts": datetime.utcnow().isoformat()}


# ── Alerters ──────────────────────────────────────────────────────────────────
async def alert_email(cfg: dict, result: dict, recovered: bool):
    ec = cfg.get("email", {})
    if not ec.get("enabled"):
        return
    subject = (f"✅ RECOVERED: {result['name']}" if recovered
               else f"🔴 DOWN: {result['name']}")
    body = (
        f"Site      : {result['name']}\n"
        f"URL       : {result['url']}\n"
        f"Status    : {'UP' if recovered else 'DOWN'}\n"
        f"Error     : {result.get('error', 'N/A')}\n"
        f"HTTP Code : {result.get('status', 'N/A')}\n"
        f"Time      : {result['ts']} UTC\n"
    )
    try:
        msg = MIMEMultipart()
        msg["From"]    = ec["from"]
        msg["To"]      = ec["to"]
        msg["Subject"] = subject
        msg.attach(MIMEText(body, "plain"))
        with smtplib.SMTP_SSL(ec["smtp_host"], ec.get("smtp_port", 465)) as srv:
            srv.login(ec["username"], ec["password"])
            srv.sendmail(ec["from"], ec["to"], msg.as_string())
        log.info("📧 Email alert sent for %s", result["name"])
    except Exception as e:
        log.error("Email error: %s", e)


async def alert_telegram(cfg: dict, result: dict, recovered: bool):
    tc = cfg.get("telegram", {})
    if not tc.get("enabled"):
        return
    emoji = "✅" if recovered else "🔴"
    state = "RECOVERED" if recovered else "DOWN"
    text  = (
        f"{emoji} *{state}: {result['name']}*\n"
        f"URL: `{result['url']}`\n"
        f"Error: `{result.get('error', 'OK')}`\n"
        f"Code: `{result.get('status', 'N/A')}`\n"
        f"Time: `{result['ts']} UTC`"
    )
    url = f"https://api.telegram.org/bot{tc['token']}/sendMessage"
    async with aiohttp.ClientSession() as s:
        try:
            await s.post(url, json={"chat_id": tc["chat_id"],
                                    "text": text, "parse_mode": "Markdown"})
            log.info("📨 Telegram alert sent for %s", result["name"])
        except Exception as e:
            log.error("Telegram error: %s", e)


async def alert_discord(cfg: dict, result: dict, recovered: bool):
    dc = cfg.get("discord", {})
    if not dc.get("enabled"):
        return
    color  = 0x2ECC71 if recovered else 0xE74C3C
    state  = "✅ RECOVERED" if recovered else "🔴 DOWN"
    embed  = {
        "title"      : f"{state}: {result['name']}",
        "url"        : result["url"],
        "color"      : color,
        "description": (
            f"**Error:** `{result.get('error', 'OK')}`\n"
            f"**HTTP Code:** `{result.get('status', 'N/A')}`\n"
            f"**Latency:** `{result.get('latency_ms', 'N/A')} ms`"
        ),
        "footer"     : {"text": f"{result['ts']} UTC"},
    }
    async with aiohttp.ClientSession() as s:
        try:
            await s.post(dc["webhook_url"], json={"embeds": [embed]})
            log.info("🎮 Discord alert sent for %s", result["name"])
        except Exception as e:
            log.error("Discord error: %s", e)


async def fire_alerts(cfg: dict, result: dict, recovered: bool):
    await asyncio.gather(
        alert_email(cfg, result, recovered),
        alert_telegram(cfg, result, recovered),
        alert_discord(cfg, result, recovered),
    )


# ── Core monitor loop ─────────────────────────────────────────────────────────
async def monitor_once(session: aiohttp.ClientSession, cfg: dict):
    sites   = cfg["sites"]
    tasks   = [check_url(session, s) for s in sites]
    results = await asyncio.gather(*tasks)

    for r in results:
        url      = r["url"]
        prev     = site_state.get(url, {"ok": True, "alerted": False})
        was_up   = prev["ok"]
        is_up    = r["ok"]
        alerted  = prev.get("alerted", False)

        icon = "🟢" if is_up else "🔴"
        log.info("%s  %-35s  %s  %s ms",
                 icon, r["name"], r.get("status", "ERR"), r.get("latency_ms", "--"))

        save_event({**r, "event": "check"})

        if was_up and not is_up and not alerted:
            log.warning("🚨 ALERT: %s is DOWN — %s", r["name"], r["error"])
            await fire_alerts(cfg, r, recovered=False)
            site_state[url] = {"ok": False, "alerted": True}

        elif not was_up and is_up:
            log.info("✅ RECOVERED: %s is back UP", r["name"])
            await fire_alerts(cfg, r, recovered=True)
            site_state[url] = {"ok": True, "alerted": False}

        else:
            site_state[url] = {"ok": is_up, "alerted": alerted and not is_up}


async def run():
    cfg      = load_config()
    interval = cfg.get("interval_seconds", 60)
    log.info("🚀 Monitor started — checking %d site(s) every %ds",
             len(cfg["sites"]), interval)

    connector = aiohttp.TCPConnector(limit=50, ssl=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        while True:
            await monitor_once(session, cfg)
            await asyncio.sleep(interval)


if __name__ == "__main__":
    asyncio.run(run())
