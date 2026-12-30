# Clip bot v2

## Setup
1. Run `run.bat` once (Windows) or: `python -m venv venv`, activate, `pip install -r requirements.txt`.
2. Fill `.env` (copy `env.example`). You need a MongoDB URI (Atlas free tier works).
3. YouTube: `client_secret.json` in this folder, then `python auth.py` once (creates `token.json`).
4. Instagram (optional, see below).
5. Add the bot to your log group, run it, send `/id` in the group, put that number in `LOG_GROUP`.

## Instagram setup
Needs an Instagram **Business or Creator** account linked to a Facebook **Page**.
1. developers.facebook.com -> create an app (type: Business).
2. Open the Graph API Explorer, pick your app, add permissions
   `instagram_basic`, `instagram_content_publish`, `pages_show_list`, `pages_read_engagement`,
   generate the token and copy it.
3. Run `python ig_setup.py`, paste app id, app secret and that token.
4. Copy the printed `IG_USER_ID` and `IG_ACCESS_TOKEN` into `.env`.
Instagram allows 100 API posts per 24 hours. Reels can be 3 seconds to 15 minutes.

## Using it
1. Send a video. Short videos ask "upload as it is or cut?". Long ones ask the clip length.
2. Pick platform (YouTube / Instagram / both) and the gap between uploads (30 min to 1 day).
3. The bot sends each clip back and asks for its caption. First line = YouTube title.
   Buttons: Skip, Same for all, Cancel job. After saving, tap Edit to change it.
4. When captions are done the clips are queued, one upload per gap, in part order.

Commands: `/queue`, `/edit #12`, `/delete #12`, `/pause`, `/resume`, `/go`, `/cancel`, `/help`.
Ids (#12) are never reused. A clip's id and file are deleted once it has uploaded everywhere.
Times shown follow `TIMEZONE` in `.env`.

BotFather -> /setcommands:
```
queue - Show the upload queue
edit - Edit a clip, e.g. /edit #12
delete - Delete a clip, e.g. /delete #12
pause - Pause uploading
resume - Resume uploading
go - Queue unfinished drafts
cancel - Cancel what I'm asking
help - Show help
```
