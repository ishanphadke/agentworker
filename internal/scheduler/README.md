# internal/scheduler

The in-process scheduler — the feature that makes a worker a worker rather than a chatbot, and the fourth load-bearing primitive.

What lives here:

- **Triggers**: cron expressions, fixed intervals, and one-shot dates attached to agent definitions ("summarize my RSS feeds every morning at 7").
- **Persistent job store**: jobs live in the shared SQLite database and survive restarts. No broker, no external cron, no separate worker process.
- **Misfire policy**: explicit per-job catch-up behavior for the reality of local hardware — the laptop was asleep at 9am, so does the job run now, once, or skip? This is a first-class setting, not an accident.
- **Job runs are agent runs**: a scheduled execution goes through the same engine, permissions, and tracing as an interactive one. If it hits an `ask` verdict, it parks durably until the human approves from the dashboard.

The scheduler is also the heartbeat for internal work: it triggers sleep-time memory consolidation (internal/memory) during idle windows.
