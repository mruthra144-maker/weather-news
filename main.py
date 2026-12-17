#!/usr/bin/env python3
"""
Daily Weather and News Briefing  (single file, Python standard library only)

Pipeline (one run, no menus, built for GitHub Actions):
  Open-Meteo weather  +  top 2 international news  +  top 2 Indian news
  -> clean table based email -> Gmail SMTP, sent at an exact wall-clock time.

Required environment variables (set them as GitHub repository secrets):
  GMAIL_ADDRESS        sender Gmail address
  GMAIL_APP_PASSWORD   16 character Google App Password (not the normal password)
  MAIL_RECEIVER        recipient address (comma separated for several)

Optional environment variables:
  SEND_AT              exact send time, HH:MM or HH:MM:SS in TIMEZONE (empty = send now)
  MAX_WAIT_MINUTES     longest the job may wait for SEND_AT (default 25)
  TIMEZONE             IANA name, default Asia/Kolkata
  LOCATION_NAME, LATITUDE, LONGITUDE   override the inline coordinates below
  DRY_RUN              "true" builds report.html and does not send

Command line:  python main.py [--dry-run]
"""

import html
import json
import os
import re
import smtplib
import ssl
import sys
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from email.utils import formatdate, make_msgid, parsedate_to_datetime
from pathlib import Path
from urllib import error, parse, request

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover
    ZoneInfo = None

# ----------------------------------------------------------------------------
# CONFIGURATION  (edit the coordinates here, inline)
# ----------------------------------------------------------------------------
LOCATION_NAME = "Home"
LATITUDE = 13.0827          # decimal degrees, exact place where you stay
LONGITUDE = 80.2707
TIMEZONE = "Asia/Kolkata"

FORECAST_HOURS = 12         # rows in the hourly table
NEWS_PER_SECTION = 2
PREFETCH_SECONDS = 25       # data is fetched this long before SEND_AT
REPORT_FILE = Path("report.html")

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPEN_METEO_AQ_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
USER_AGENT = "daily-briefing/2.0 (github-actions; python-urllib)"

# Feeds are tried in order; the first that returns enough items is used.
NEWS_FEEDS = {
    "International": [
        ("BBC News", "https://feeds.bbci.co.uk/news/world/rss.xml"),
        ("Al Jazeera", "https://www.aljazeera.com/xml/rss/all.xml"),
        ("The Guardian", "https://www.theguardian.com/world/rss"),
    ],
    "India": [
        ("The Hindu", "https://www.thehindu.com/news/national/feeder/default.rss"),
        ("Times of India", "https://timesofindia.indiatimes.com/rssfeeds/-2128936835.cms"),
        ("NDTV", "https://feeds.feedburner.com/ndtvnews-india-news"),
    ],
}

WEATHER_CODES = {
    0: "Clear sky", 1: "Mainly clear", 2: "Partly cloudy", 3: "Overcast",
    45: "Fog", 48: "Rime fog", 51: "Light drizzle", 53: "Moderate drizzle",
    55: "Dense drizzle", 56: "Light freezing drizzle", 57: "Freezing drizzle",
    61: "Slight rain", 63: "Moderate rain", 65: "Heavy rain",
    66: "Light freezing rain", 67: "Freezing rain", 71: "Slight snow",
    73: "Moderate snow", 75: "Heavy snow", 77: "Snow grains",
    80: "Slight rain showers", 81: "Moderate rain showers",
    82: "Violent rain showers", 85: "Slight snow showers",
    86: "Heavy snow showers", 95: "Thunderstorm",
    96: "Thunderstorm with slight hail", 99: "Thunderstorm with heavy hail",
}


class AppError(Exception):
    pass


# ----------------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------------
def env(name, default=""):
    return (os.environ.get(name) or default).strip()


def get_tz(name):
    if ZoneInfo:
        try:
            return ZoneInfo(name)
        except Exception:
            print(f"Warning: unknown timezone '{name}', falling back to UTC", flush=True)
    return timezone.utc


LOG_TZ = timezone.utc


def log(msg, tz=None):
    stamp = datetime.now(tz or LOG_TZ).strftime("%H:%M:%S.%f")[:-3]
    print(f"[{stamp}] {msg}", flush=True)


def num(value, digits=1, unit="", default="n/a"):
    if value is None:
        return default
    try:
        return f"{float(value):.{digits}f}{unit}"
    except (TypeError, ValueError):
        return default


def compass(deg):
    if deg is None:
        return ""
    names = ["N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE",
             "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW"]
    return names[int((float(deg) % 360) / 22.5 + 0.5) % 16]


def describe(code):
    try:
        return WEATHER_CODES.get(int(code), f"Code {code}")
    except (TypeError, ValueError):
        return "Unknown"


def aqi_label(aqi):
    if aqi is None:
        return "n/a"
    aqi = float(aqi)
    for limit, label in ((50, "Good"), (100, "Moderate"),
                         (150, "Unhealthy for sensitive groups"),
                         (200, "Unhealthy"), (300, "Very unhealthy")):
        if aqi <= limit:
            return label
    return "Hazardous"


def uv_label(uv):
    if uv is None:
        return "n/a"
    uv = float(uv)
    for limit, label in ((2.9, "Low"), (5.9, "Moderate"), (7.9, "High"), (10.9, "Very high")):
        if uv <= limit:
            return label
    return "Extreme"


# ----------------------------------------------------------------------------
# HTTP
# ----------------------------------------------------------------------------
def http_get(url, accept, timeout=25, retries=3):
    headers = {"User-Agent": USER_AGENT, "Accept": accept}
    last = None
    for attempt in range(1, retries + 1):
        req = request.Request(url, headers=headers)
        try:
            with request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except error.HTTPError as exc:
            last = AppError(f"HTTP {exc.code} from {parse.urlparse(url).netloc}")
            if exc.code not in (429, 500, 502, 503, 504):
                raise last
        except (error.URLError, TimeoutError, ConnectionError, OSError) as exc:
            last = AppError(f"Network error for {parse.urlparse(url).netloc}: {exc}")
        if attempt < retries:
            time.sleep(2 * attempt)
    raise last or AppError("Request failed")


def http_json(url, retries=3):
    try:
        return json.loads(http_get(url, "application/json", retries=retries).decode("utf-8"))
    except ValueError as exc:
        raise AppError(f"Invalid JSON from {parse.urlparse(url).netloc}: {exc}")


# ----------------------------------------------------------------------------
# Weather (Open-Meteo, no API key)
# ----------------------------------------------------------------------------
def fetch_weather(cfg):
    lat, lon = cfg["latitude"], cfg["longitude"]
    params = {
        "latitude": f"{lat:.5f}",
        "longitude": f"{lon:.5f}",
        "current": ",".join([
            "temperature_2m", "relative_humidity_2m", "apparent_temperature",
            "precipitation", "weather_code", "cloud_cover", "surface_pressure",
            "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m",
        ]),
        "hourly": ",".join([
            "temperature_2m", "precipitation_probability", "precipitation",
            "weather_code", "wind_speed_10m", "visibility", "uv_index",
        ]),
        "daily": ",".join([
            "weather_code", "temperature_2m_max", "temperature_2m_min",
            "precipitation_sum", "precipitation_probability_max",
            "sunrise", "sunset", "uv_index_max", "wind_speed_10m_max",
        ]),
        "timezone": "auto",
        "forecast_days": 2,
    }
    data = http_json(f"{OPEN_METEO_URL}?{parse.urlencode(params)}")

    air = None
    try:
        aq = {"latitude": f"{lat:.5f}", "longitude": f"{lon:.5f}",
              "current": "us_aqi,pm2_5,pm10", "timezone": "auto"}
        air = http_json(f"{OPEN_METEO_AQ_URL}?{parse.urlencode(aq)}", retries=2).get("current")
    except AppError as exc:
        log(f"Air quality skipped: {exc}")
    return build_snapshot(cfg, data, air)


def build_snapshot(cfg, data, air):
    try:
        cur, hourly, daily = data["current"], data["hourly"], data["daily"]
        times = hourly["time"]
        cur_hour = cur["time"][:13] + ":00"
        start = next((i for i, t in enumerate(times) if t >= cur_hour), 0)
        stop = min(start + FORECAST_HOURS, len(times))

        hours = []
        for i in range(start, stop):
            vis = hourly["visibility"][i]
            hours.append({
                "time": times[i][11:16],
                "condition": describe(hourly["weather_code"][i]),
                "temp": hourly["temperature_2m"][i],
                "rain_prob": hourly["precipitation_probability"][i],
                "rain_mm": hourly["precipitation"][i],
                "wind": hourly["wind_speed_10m"][i],
                "visibility_km": vis / 1000.0 if vis is not None else None,
                "uv": hourly["uv_index"][i],
            })

        snap = {
            "location": cfg["location_name"],
            "latitude": data.get("latitude"),
            "longitude": data.get("longitude"),
            "elevation_m": data.get("elevation"),
            "timezone": data.get("timezone"),
            "observed_at": cur["time"].replace("T", " "),
            "current": {
                "condition": describe(cur["weather_code"]),
                "temp": cur["temperature_2m"],
                "feels_like": cur["apparent_temperature"],
                "humidity": cur["relative_humidity_2m"],
                "precip_mm": cur["precipitation"],
                "cloud": cur["cloud_cover"],
                "pressure": cur["surface_pressure"],
                "wind": cur["wind_speed_10m"],
                "wind_dir": compass(cur["wind_direction_10m"]),
                "gusts": cur["wind_gusts_10m"],
                "visibility_km": hours[0]["visibility_km"] if hours else None,
                "uv": hours[0]["uv"] if hours else None,
            },
            "today": {
                "condition": describe(daily["weather_code"][0]),
                "t_max": daily["temperature_2m_max"][0],
                "t_min": daily["temperature_2m_min"][0],
                "rain_mm": daily["precipitation_sum"][0],
                "rain_prob_max": daily["precipitation_probability_max"][0],
                "sunrise": daily["sunrise"][0][11:16],
                "sunset": daily["sunset"][0][11:16],
                "uv_max": daily["uv_index_max"][0],
                "wind_max": daily["wind_speed_10m_max"][0],
            },
            "hours": hours,
            "air": None,
        }
    except (KeyError, IndexError, TypeError) as exc:
        raise AppError(f"Unexpected Open-Meteo response ({type(exc).__name__}: {exc})")

    if air and air.get("us_aqi") is not None:
        snap["air"] = {"aqi": air.get("us_aqi"), "pm2_5": air.get("pm2_5"),
                       "pm10": air.get("pm10")}
    return snap


# ----------------------------------------------------------------------------
# News (public RSS feeds, no API key)
# ----------------------------------------------------------------------------
def clean_text(raw, limit=220):
    text = html.unescape(re.sub(r"<[^>]+>", " ", raw or ""))
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) > limit:
        text = text[:limit].rsplit(" ", 1)[0].rstrip(",;:.") + "..."
    return text


def parse_feed(xml_bytes, source, tz, limit):
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise AppError(f"{source}: feed is not valid XML ({exc})")

    def local(tag):
        return tag.rsplit("}", 1)[-1]

    items = []
    seen = set()
    for node in root.iter():
        if local(node.tag) not in ("item", "entry"):
            continue
        fields = {}
        for child in node:
            name = local(child.tag)
            if name == "link":
                fields.setdefault("link", child.attrib.get("href") or (child.text or ""))
            elif name in ("title", "description", "summary", "pubDate", "published", "updated"):
                fields.setdefault(name, child.text or "")
        title = clean_text(fields.get("title"), 200)
        link = (fields.get("link") or "").strip()
        if not title or not link.lower().startswith(("http://", "https://")):
            continue
        key = title.lower()
        if key in seen:
            continue
        seen.add(key)

        when = ""
        raw_date = fields.get("pubDate") or fields.get("published") or fields.get("updated")
        if raw_date:
            try:
                try:
                    dt = parsedate_to_datetime(raw_date)
                except (TypeError, ValueError):
                    dt = datetime.fromisoformat(raw_date.strip().replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                when = dt.astimezone(tz).strftime("%d %b, %H:%M")
            except (TypeError, ValueError):
                when = ""
        summary = clean_text(fields.get("description") or fields.get("summary"))
        if summary.lower().startswith(title.lower()[:40]):
            summary = ""
        items.append({"title": title, "link": link, "source": source,
                      "when": when, "summary": summary})
        if len(items) >= limit:
            break
    return items


def fetch_news(tz):
    result = {}
    for section, feeds in NEWS_FEEDS.items():
        picked = []
        for source, url in feeds:
            try:
                raw = http_get(url, "application/rss+xml, application/xml, text/xml", retries=2)
                items = parse_feed(raw, source, tz, NEWS_PER_SECTION)
                if items:
                    picked = items
                    log(f"News [{section}]: {len(items)} item(s) from {source}")
                    break
                log(f"News [{section}]: {source} returned no items")
            except AppError as exc:
                log(f"News [{section}]: {exc}")
        result[section] = picked
    return result


# ----------------------------------------------------------------------------
# Email (neutral colours, tables only, no emojis)
# ----------------------------------------------------------------------------
def e(value):
    return html.escape(str(value), quote=True)


BORDER = "#dcdfe3"
TEXT = "#1f2933"
MUTED = "#6b7280"


def kv_table(rows):
    out = ['<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
           'style="border-collapse:collapse;">']
    for label, value in rows:
        out.append(
            f'<tr><td width="34%" style="padding:8px 10px;border:1px solid {BORDER};background:#f5f6f7;'
            f'color:#374151;font-size:13px;">{e(label)}</td>'
            f'<td style="padding:8px 10px;border:1px solid {BORDER};color:{TEXT};font-size:13px;">{e(value)}</td></tr>')
    out.append("</table>")
    return "".join(out)


def grid_table(headers, rows):
    out = ['<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
           'style="border-collapse:collapse;"><tr>']
    for h in headers:
        out.append(f'<th align="left" style="padding:8px 10px;border:1px solid {BORDER};'
                   f'background:#eceef0;color:#374151;font-size:12px;font-weight:600;">{e(h)}</th>')
    out.append("</tr>")
    for row in rows:
        out.append("<tr>" + "".join(
            f'<td style="padding:7px 10px;border:1px solid {BORDER};color:{TEXT};font-size:13px;">{e(c)}</td>'
            for c in row) + "</tr>")
    out.append("</table>")
    return "".join(out)


def news_table(items):
    if not items:
        return (f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
                f'style="border-collapse:collapse;"><tr><td style="padding:10px;border:1px solid {BORDER};'
                f'color:{MUTED};font-size:13px;">News feed unavailable at this time.</td></tr></table>')
    out = ['<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
           'style="border-collapse:collapse;">']
    for n, item in enumerate(items, 1):
        meta = " | ".join(x for x in (item["source"], item["when"]) if x)
        summary = (f'<div style="font-size:13px;color:#374151;margin-top:4px;line-height:1.45;">'
                   f'{e(item["summary"])}</div>') if item["summary"] else ""
        out.append(
            f'<tr><td width="28" valign="top" style="padding:10px;border:1px solid {BORDER};background:#f5f6f7;'
            f'color:#374151;font-size:13px;">{n}</td>'
            f'<td style="padding:10px;border:1px solid {BORDER};">'
            f'<a href="{e(item["link"])}" style="color:{TEXT};font-size:14px;font-weight:600;'
            f'text-decoration:underline;">{e(item["title"])}</a>'
            f'<div style="font-size:11px;color:{MUTED};margin-top:3px;">{e(meta)}</div>{summary}</td></tr>')
    out.append("</table>")
    return "".join(out)


def section(heading, body):
    return (f'<tr><td style="padding:18px 24px 0 24px;">'
            f'<div style="font-size:12px;letter-spacing:1px;text-transform:uppercase;'
            f'color:#4b5563;padding-bottom:6px;">{e(heading)}</div>{body}</td></tr>')


def summary_line(snap):
    cur, today = snap["current"], snap["today"]
    return (f"{cur['condition']}, {num(cur['temp'], 0)} C now (feels like {num(cur['feels_like'], 0)} C). "
            f"Today {num(today['t_min'], 0)} to {num(today['t_max'], 0)} C, "
            f"rain chance up to {num(today['rain_prob_max'], 0)} %.")


def build_email(cfg, snap, news, tz, when):
    cur, today, air = snap["current"], snap["today"], snap["air"]
    current_rows = [
        ("Condition", cur["condition"]),
        ("Temperature", f"{num(cur['temp'])} °C (feels like {num(cur['feels_like'])} °C)"),
        ("Humidity", num(cur["humidity"], 0, " %")),
        ("Wind", f"{num(cur['wind'], 0)} km/h {cur['wind_dir']}, gusts {num(cur['gusts'], 0)} km/h"),
        ("Cloud cover", num(cur["cloud"], 0, " %")),
        ("Pressure", num(cur["pressure"], 0, " hPa")),
        ("Precipitation now", num(cur["precip_mm"], 1, " mm")),
        ("Visibility", num(cur["visibility_km"], 1, " km")),
        ("UV index", f"{num(cur['uv'], 1)} ({uv_label(cur['uv'])})"),
    ]
    if air:
        current_rows.append(("Air quality (US AQI)",
                             f"{num(air['aqi'], 0)} ({aqi_label(air['aqi'])}), "
                             f"PM2.5 {num(air['pm2_5'], 1)}, PM10 {num(air['pm10'], 1)}"))
    today_rows = [
        ("Outlook", today["condition"]),
        ("Temperature range", f"{num(today['t_min'], 0)} to {num(today['t_max'], 0)} °C"),
        ("Rain", f"{num(today['rain_mm'], 1)} mm, up to {num(today['rain_prob_max'], 0)} % probability"),
        ("Peak wind", num(today["wind_max"], 0, " km/h")),
        ("UV maximum", f"{num(today['uv_max'], 1)} ({uv_label(today['uv_max'])})"),
        ("Sunrise / Sunset", f"{today['sunrise']} / {today['sunset']}"),
    ]
    hour_rows = [(h["time"], h["condition"], num(h["temp"], 1, " °C"), num(h["rain_prob"], 0, " %"),
                  num(h["rain_mm"], 1), num(h["wind"], 0), num(h["visibility_km"], 1))
                 for h in snap["hours"]]

    stamp = when.strftime("%d %b %Y, %H:%M")
    subject = f"Weather and News Briefing - {snap['location']} - {stamp}"
    location_line = (f"{snap['location']}  |  {num(snap['latitude'], 4)}, {num(snap['longitude'], 4)}"
                     f"  |  Elevation {num(snap['elevation_m'], 0, ' m')}")

    sections = [
        section("Summary", f'<div style="font-size:14px;color:{TEXT};line-height:1.5;">{e(summary_line(snap))}</div>'),
        section("Current conditions", kv_table(current_rows)),
        section("Today", kv_table(today_rows)),
        section(f"Next {len(hour_rows)} hours",
                grid_table(["Time", "Condition", "Temp", "Rain prob.", "Rain mm", "Wind km/h", "Vis. km"], hour_rows)),
        section("International news - top stories", news_table(news.get("International", []))),
        section("India news - top stories", news_table(news.get("India", []))),
    ]
    generated = when.strftime("%d %b %Y, %H:%M:%S %Z")
    html_body = f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"></head>
<body style="margin:0;padding:0;background:#f3f4f6;font-family:Arial,Helvetica,sans-serif;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#f3f4f6;">
<tr><td align="center" style="padding:20px 8px;">
<table role="presentation" width="640" cellpadding="0" cellspacing="0"
       style="width:100%;max-width:640px;background:#ffffff;border:1px solid {BORDER};">
<tr><td style="padding:20px 24px;border-bottom:2px solid #4b5563;">
  <div style="font-size:20px;color:{TEXT};font-weight:600;">Weather and News Briefing</div>
  <div style="font-size:12px;color:{MUTED};margin-top:6px;">{e(location_line)}</div>
  <div style="font-size:12px;color:{MUTED};margin-top:2px;">Weather observed {e(snap['observed_at'])} ({e(snap['timezone'])})</div>
</td></tr>
{''.join(sections)}
<tr><td style="padding:20px 24px;">
  <div style="border-top:1px solid {BORDER};padding-top:10px;font-size:11px;color:{MUTED};line-height:1.5;">
  Weather: Open-Meteo. News: public RSS feeds of the publishers named above. Generated {e(generated)}.</div>
</td></tr>
</table></td></tr></table></body></html>"""

    lines = ["WEATHER AND NEWS BRIEFING", location_line,
             f"Weather observed {snap['observed_at']} ({snap['timezone']})", "",
             summary_line(snap), "", "CURRENT CONDITIONS"]
    lines += [f"  {k}: {v}" for k, v in current_rows]
    lines += ["", "TODAY"] + [f"  {k}: {v}" for k, v in today_rows]
    lines += ["", f"NEXT {len(hour_rows)} HOURS",
              "  Time | Condition | Temp | Rain prob. | Rain mm | Wind km/h | Vis. km"]
    lines += ["  " + " | ".join(str(c) for c in r) for r in hour_rows]
    for heading, key in (("INTERNATIONAL NEWS", "International"), ("INDIA NEWS", "India")):
        lines += ["", heading]
        items = news.get(key, [])
        if not items:
            lines.append("  News feed unavailable at this time.")
        for n, item in enumerate(items, 1):
            lines.append(f"  {n}. {item['title']} ({item['source']}"
                         + (f", {item['when']}" if item["when"] else "") + ")")
            if item["summary"]:
                lines.append(f"     {item['summary']}")
            lines.append(f"     {item['link']}")
    lines += ["", f"Weather: Open-Meteo. News: publisher RSS feeds. Generated {generated}."]
    return subject, html_body, "\n".join(lines)


# ----------------------------------------------------------------------------
# SMTP (Gmail)
# ----------------------------------------------------------------------------
def send_email(subject, html_body, text_body, retries=3):
    sender = env("GMAIL_ADDRESS")
    password = env("GMAIL_APP_PASSWORD").replace(" ", "")
    receivers = [r.strip() for r in re.split(r"[,;]", env("MAIL_RECEIVER")) if r.strip()]
    missing = [n for n, v in (("GMAIL_ADDRESS", sender), ("GMAIL_APP_PASSWORD", password),
                              ("MAIL_RECEIVER", receivers)) if not v]
    if missing:
        raise AppError("Missing required secret(s): " + ", ".join(missing))

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = f"Weather Briefing <{sender}>"
    msg["To"] = ", ".join(receivers)
    msg["Date"] = formatdate(localtime=True)
    msg["Message-ID"] = make_msgid(domain=sender.split("@")[-1])
    msg.set_content(text_body)
    msg.add_alternative(html_body, subtype="html")

    last = None
    for attempt in range(1, retries + 1):
        try:
            with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=30,
                                  context=ssl.create_default_context()) as server:
                server.login(sender, password)
                server.send_message(msg)
            return receivers
        except smtplib.SMTPAuthenticationError:
            raise AppError("Gmail rejected the login. Use a Google App Password "
                           "(2-Step Verification must be on) in GMAIL_APP_PASSWORD.")
        except (smtplib.SMTPException, OSError) as exc:
            last = exc
            if attempt < retries:
                time.sleep(3 * attempt)
    raise AppError(f"Email could not be sent: {last}")


# ----------------------------------------------------------------------------
# Exact-time scheduling inside the run
# ----------------------------------------------------------------------------
def parse_send_at(text):
    m = re.fullmatch(r"(\d{1,2}):(\d{2})(?::(\d{2}))?", (text or "").strip())
    if not m:
        raise AppError(f"SEND_AT must look like HH:MM or HH:MM:SS, got '{text}'")
    h, mi, s = int(m.group(1)), int(m.group(2)), int(m.group(3) or 0)
    if h > 23 or mi > 59 or s > 59:
        raise AppError(f"SEND_AT is not a valid time: '{text}'")
    return h, mi, s


def compute_target(send_at, tz, max_wait_s, now=None):
    """Returns the target datetime if it is in the future and within max_wait_s,
    otherwise None (meaning: do not wait, send immediately)."""
    if not send_at:
        return None
    h, mi, s = parse_send_at(send_at)
    now = now or datetime.now(tz)
    target = now.replace(hour=h, minute=mi, second=s, microsecond=0)
    delta = (target - now).total_seconds()
    if delta <= 0:
        log(f"SEND_AT {send_at} has already passed by {-delta:.0f}s (delayed start); sending now", tz)
        return None
    if delta > max_wait_s:
        log(f"SEND_AT {send_at} is {delta / 60:.0f} min away, more than the "
            f"{max_wait_s / 60:.0f} min limit; sending now (manual run?)", tz)
        return None
    return target


def wait_until(target_ts):
    """Sleep until time.time() >= target_ts with millisecond level accuracy."""
    while True:
        remaining = target_ts - time.time()
        if remaining <= 0:
            return
        if remaining > 2:
            time.sleep(min(remaining - 1.5, 30))
        elif remaining > 0.05:
            time.sleep(remaining / 2)
        else:
            time.sleep(0.0005)


# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def load_cfg():
    cfg = {
        "location_name": env("LOCATION_NAME", LOCATION_NAME),
        "timezone": env("TIMEZONE", TIMEZONE),
    }
    try:
        cfg["latitude"] = float(env("LATITUDE", str(LATITUDE)))
        cfg["longitude"] = float(env("LONGITUDE", str(LONGITUDE)))
    except ValueError:
        raise AppError("LATITUDE and LONGITUDE must be numbers.")
    if not (-90 <= cfg["latitude"] <= 90 and -180 <= cfg["longitude"] <= 180):
        raise AppError("Latitude or longitude is out of range.")
    return cfg


def main():
    dry_run = "--dry-run" in sys.argv or env("DRY_RUN").lower() in ("1", "true", "yes")
    cfg = load_cfg()
    global LOG_TZ
    tz = LOG_TZ = get_tz(cfg["timezone"])
    log(f"Start. Location {cfg['location_name']} ({cfg['latitude']}, {cfg['longitude']}), "
        f"timezone {cfg['timezone']}, dry_run={dry_run}", tz)

    if not dry_run:
        missing = [n for n in ("GMAIL_ADDRESS", "GMAIL_APP_PASSWORD", "MAIL_RECEIVER") if not env(n)]
        if missing:
            raise AppError("Missing required secret(s): " + ", ".join(missing))

    max_wait = int(env("MAX_WAIT_MINUTES", "25") or 25) * 60
    target = None if dry_run else compute_target(env("SEND_AT"), tz, max_wait)

    if target:
        log(f"Waiting for exact send time {target.strftime('%H:%M:%S')} ({cfg['timezone']})", tz)
        wait_until(target.timestamp() - PREFETCH_SECONDS)

    log("Fetching weather (Open-Meteo)", tz)
    snap = fetch_weather(cfg)
    log(f"Weather: {snap['current']['condition']}, {num(snap['current']['temp'])} C", tz)

    log("Fetching news (RSS)", tz)
    news = fetch_news(tz)

    subject, html_body, text_body = build_email(cfg, snap, news, tz, datetime.now(tz))
    REPORT_FILE.write_text(html_body, encoding="utf-8")
    log(f"Report built ({len(html_body)} bytes), saved to {REPORT_FILE}", tz)

    if dry_run:
        log("Dry run: email not sent", tz)
        return

    if target:
        wait_until(target.timestamp())
    triggered = datetime.now(tz)
    receivers = send_email(subject, html_body, text_body)
    done = datetime.now(tz)
    drift = ""
    if target:
        drift = f", send started {(triggered.timestamp() - target.timestamp()) * 1000:.0f} ms after target"
    log(f"Email accepted by Gmail for {', '.join(receivers)} at "
        f"{done.strftime('%H:%M:%S')}{drift}", tz)


if __name__ == "__main__":
    try:
        main()
    except AppError as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
    except KeyboardInterrupt:
        sys.exit(130)
