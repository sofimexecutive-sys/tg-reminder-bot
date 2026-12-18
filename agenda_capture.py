"""Optional, narrowly scoped Telegram agenda source. Does not send Telegram messages."""
import json
import os
import queue
import re
import threading
import time

PREFIX = "agenda/v1/"
WEEK = 7 * 86400
KEY = re.compile(r"^agenda/v1/(\d{10})-([1-9]\d*)\.json$")


def agenda_record(update, chat_id, user_id, start, now):
    msg = update.get("message") or update.get("edited_message") or {}
    chat, author = msg.get("chat") or {}, msg.get("from") or {}
    if chat.get("id") != chat_id or chat.get("type") not in {"group", "supergroup"}:
        return None
    if author.get("id") != user_id or author.get("is_bot") or msg.get("sender_chat"):
        return None
    if msg.get("forward_origin") or msg.get("via_bot"):
        return None
    text, date, mid = msg.get("text"), msg.get("date"), msg.get("message_id")
    if not isinstance(text, str) or not text.strip() or text.lstrip().startswith("/"):
        return None
    if type(date) is not int or type(mid) is not int or mid <= 0:
        return None
    if not max(start, now - WEEK + 1) <= date <= now + 60:
        return None
    return {"date": date, "message_id": mid, "text": text}


class AgendaWorker:
    def __init__(self):
        self.chat_id = int(os.environ["AGENDA_CHAT_ID"])
        self.user_id = int(os.environ["AGENDA_USER_ID"])
        self.start = int(os.environ["AGENDA_CAPTURE_FROM"])
        if self.chat_id >= 0 or self.user_id <= 0 or self.start <= 0:
            raise ValueError("Invalid agenda allowlist")
        self.bucket = os.environ["AGENDA_S3_BUCKET"]
        self.items = queue.Queue(maxsize=256)
        self.ready = threading.Event()
        threading.Thread(target=self.worker, name="agenda-private-storage", daemon=True).start()

    def submit(self, update):
        if not self.ready.is_set():
            return
        item = agenda_record(update, self.chat_id, self.user_id, self.start, int(time.time()))
        if item:
            try:
                self.items.put_nowait(item)
            except queue.Full:
                print("Agenda inbound queue is full", flush=True)

    def connect(self):
        import boto3
        from botocore.config import Config
        endpoint = os.environ["AGENDA_S3_ENDPOINT"]
        if not endpoint.startswith("https://"):
            raise ValueError("Agenda storage HTTPS required")
        s3 = boto3.client(
            "s3", endpoint_url=endpoint, region_name=os.environ["AGENDA_S3_REGION"],
            aws_access_key_id=os.environ["AGENDA_S3_KEY"],
            aws_secret_access_key=os.environ["AGENDA_S3_SECRET"],
            config=Config(
                connect_timeout=3, read_timeout=4,
                retries={"mode": "standard", "total_max_attempts": 2},
                s3={"addressing_style": os.getenv("AGENDA_S3_STYLE", "virtual")},
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )
        rule = {"ID": "agenda-seven-days", "Status": "Enabled",
                "Filter": {"Prefix": PREFIX}, "Expiration": {"Days": 7}}
        s3.put_bucket_lifecycle_configuration(Bucket=self.bucket, LifecycleConfiguration={"Rules": [rule]})
        rules = s3.get_bucket_lifecycle_configuration(Bucket=self.bucket).get("Rules", [])
        if not any(r.get("Status") == "Enabled" and r.get("Filter", {}).get("Prefix") == PREFIX
                   and r.get("Expiration", {}).get("Days") == 7 for r in rules):
            raise RuntimeError("Agenda retention not verified")
        return s3

    def prune(self, s3, now):
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=PREFIX):
            for entry in page.get("Contents", []):
                key = entry["Key"]
                match = KEY.fullmatch(key)
                if match and int(match[1]) <= now - WEEK:
                    s3.delete_object(Bucket=self.bucket, Key=key)

    def put(self, s3, key, item):
        s3.put_object(Bucket=self.bucket, Key=key, ContentType="application/json",
                      Body=json.dumps(item, ensure_ascii=False).encode("utf-8"))

    def worker(self):
        while True:
            try:
                s3 = self.connect()
                self.prune(s3, int(time.time()))
                self.put(s3, PREFIX + "health.json", {"status": "ready", "started_at": int(time.time())})
                self.ready.set()
                print("Agenda capture ready: private store and retention verified", flush=True)
                next_prune = time.monotonic() + 60
                while True:
                    if time.monotonic() >= next_prune:
                        self.prune(s3, int(time.time()))
                        next_prune = time.monotonic() + 60
                    try:
                        item = self.items.get(timeout=5)
                    except queue.Empty:
                        continue
                    if item["date"] > int(time.time()) - WEEK:
                        key = f'{PREFIX}{item["date"]}-{item["message_id"]}.json'
                        self.put(s3, key, item)
            except Exception as exc:
                self.ready.clear()
                # Exception text can contain request data or credentials; never log it.
                detail = getattr(exc, "response", {}).get("Error", {}).get("Code", "")
                safe_code = detail if re.fullmatch(r"[a-zA-Z0-9_-]{1,60}", detail) else ""
                print(f"Agenda storage unavailable: {type(exc).__name__} {safe_code}", flush=True)
                time.sleep(30)
