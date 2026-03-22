# Virtuals.io Price Tracker

A Python bot that tracks AI agent price movements on [Virtuals Protocol](https://virtuals.io) (Base chain) and uses Claude AI to analyze market trends.

## Features

- Polls Virtuals Protocol API every 5 minutes
- Stores historical snapshots in SQLite
- Detects significant price movers (1h and 24h)
- AI-powered market analysis via Claude
- Telegram alerts for significant moves

## Installation

```bash
pip install -r requirements.txt
```

## Configuration

Set environment variables:

```bash
export ANTHROPIC_API_KEY=your_key   # Required for Claude analysis
export TG_TOKEN=your_bot_token      # Optional: Telegram alerts
export TG_CHAT_ID=your_chat_id      # Optional: Telegram chat
```

## Usage

```bash
# Start continuous tracking
python tracker.py

# One-shot Claude analysis from stored data
python tracker.py --report

# Show top 20 agents by 24h change
python tracker.py --top 20

# Show movers vs 2 hours ago
python tracker.py --movers 2
```

## How It Works

1. Fetches top ~400 AI agents by market cap from Virtuals API
2. Stores price snapshots in a local SQLite database
3. Every poll, compares current prices to 1 hour ago
4. Triggers Telegram alert if any agent moves ±8% in 1 hour
5. Every 3 polls, runs Claude analysis on top movers and 24h gainers

## Requirements

- Python 3.11+
- `aiohttp`
- `anthropic`
