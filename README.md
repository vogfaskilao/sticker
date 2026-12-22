# GC Forwarder panel (Railway)

Web panel for the forward/copy script: connect an account, pick a message
(text or cutout sticker) from a source GC, choose target GCs, start/stop a
loop and watch the live log.

## Deploy on Railway
1. Push this folder to a GitHub repo, then Railway -> New Project -> Deploy from repo.
2. In **Variables** add:
   - `PANEL_PASSWORD`  (required - the panel login; use a long one)
   - `SECRET_KEY`      (recommended - any long random string)
   - `IG_SESSIONID`    (optional - auto-connects after restarts)
3. Settings -> Networking -> Generate Domain, then open it and log in.

## Notes
- Keep it at **one worker** (the Procfile does). Job state lives in memory.
- A restart/redeploy stops a running job. Reconnect and start again
  (or set `IG_SESSIONID` so it reconnects by itself).
- The sessionid is held in memory only and never written to disk.
- Anyone with `PANEL_PASSWORD` controls your account - keep the URL and password private.
