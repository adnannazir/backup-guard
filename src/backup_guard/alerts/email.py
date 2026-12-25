from __future__ import annotations

import os
import smtplib
import ssl
from email.message import EmailMessage
from email.utils import formatdate, make_msgid

TIMEOUT = 20


def build_message(cfg, event) -> EmailMessage:
    msg = EmailMessage()
    msg["Subject"] = event.subject
    msg["From"] = cfg.sender
    msg["To"] = ", ".join(cfg.to)
    msg["Date"] = formatdate(localtime=True)
    msg["Message-ID"] = make_msgid("backup-guard")
    msg.set_content(event.text())
    return msg


def send_email(cfg, event) -> None:
    msg = build_message(cfg, event)
    password = os.environ.get(cfg.password_env) if cfg.password_env else None
    if cfg.password_env and password is None:
        raise RuntimeError(f"SMTP password variable {cfg.password_env} is not set")
    if cfg.ssl:
        server: smtplib.SMTP = smtplib.SMTP_SSL(
            cfg.smtp_host, cfg.smtp_port, timeout=TIMEOUT, context=ssl.create_default_context()
        )
    else:
        server = smtplib.SMTP(cfg.smtp_host, cfg.smtp_port, timeout=TIMEOUT)
    with server:
        if cfg.starttls and not cfg.ssl:
            server.starttls(context=ssl.create_default_context())
        if cfg.username:
            server.login(cfg.username, password or "")
        server.send_message(msg)
