# Personalized Telegram News Bot

A lightweight, fully async multi-user Telegram news bot in Python. It collects Google News RSS centrally once per unique `(category, country)` pair, stores articles in SQLite (WAL mode) with a strict 7-day retention limit, and delivers personalized digests over **long polling** (no webhooks, domain, or HTTPS required).

Designed to run comfortably under ~100 MB RAM on an **Oracle Cloud Always Free VM** (1 GB RAM, 1/8 OCPU burst).

## Project Structure

```text
newsbot/
  __init__.py
  main.py          # startup, handlers, APScheduler jobs
  config.py        # env loading, constants, logging setup
  db.py            # SQLite schema, version tracking, queries
  handlers.py      # Telegram commands + inline keyboards
  feeds.py         # category/country -> RSS URL mapping
  collector.py     # fetch, parse, normalize, dedupe, save
  distributor.py   # matching, HTML formatting, rate-limited sending
  maintenance.py   # 7-day cleanup, WAL checkpoint, VACUUM
tests/
  test_newsbot.py  # pytest unit & async DB tests
requirements.txt
.env.example
newsbot.service
Dockerfile
```

## Features

- **Commands:** `/start`, `/preferences`, `/categories`, `/countries`, `/latest`, `/pause`, `/resume`, `/help`, `/unsubscribe`
- **15 Categories** & **11 Countries** (`Worldwide` expands to US, GB, IN, AU)
- **Inline multi-select keyboards** that toggle checkmarks in place and persist only on **Save**
- **Delivery frequencies:** Every 30 min, 1 hour, 3 hours, Morning digest (`08:00`), Evening digest (`18:00`) using the user's timezone (default `Asia/Kolkata`)
- **Hard 7-day retention** (`RETENTION_DAYS = 7` in `newsbot/config.py`), daily cleanup at `03:00` with `PRAGMA wal_checkpoint(TRUNCATE)`, `VACUUM`, and `PRAGMA integrity_check` logging. No backups are created.

## Local Setup

```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env
# Edit .env and set BOT_TOKEN
python -m newsbot.main
```

## Running Tests

```bash
pytest -v
```

## Oracle Cloud Always Free VM Deployment

### 1. Add a 1 GB swap file (recommended for 1 GB RAM VMs)

```bash
sudo fallocate -l 1G /swapfile
sudo chmod 600 /swapfile
sudo mkswap /swapfile
sudo swapon /swapfile
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
```

### 2. Install Python & deploy the app

```bash
sudo apt update && sudo apt install -y python3 python3-venv git
sudo mkdir -p /opt/newsbot
sudo chown $USER:$USER /opt/newsbot
git clone <your-repo-url> /opt/newsbot
cd /opt/newsbot
python3 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt
```

### 3. Configure `.env`

```bash
cp /opt/newsbot/.env.example /opt/newsbot/.env
nano /opt/newsbot/.env
# Set BOT_TOKEN=<your token from @BotFather>
chmod 600 /opt/newsbot/.env
```

### 4. Install and start the systemd service

```bash
sudo cp /opt/newsbot/newsbot.service /etc/systemd/system/newsbot.service
sudo systemctl daemon-reload
sudo systemctl enable --now newsbot
```

### 5. Monitor logs with `journalctl`

```bash
sudo systemctl status newsbot
sudo journalctl -u newsbot -f
# Or inspect the rotating log file:
tail -f /opt/newsbot/logs/newsbot.log
```

## Optional Docker Deployment

```bash
docker build -t newsbot .
docker run -d --name newsbot --restart unless-stopped \
  --env-file .env \
  -v $(pwd)/data:/app/data \
  -v $(pwd)/logs:/app/logs \
  newsbot
```
