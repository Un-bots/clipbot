# Run once: python ig_setup.py
# Turns a short-lived Graph API Explorer token into a long-lived Page token
# and prints your Instagram user id. Paste the two values into .env.
import requests

app_id = input("Meta App ID: ").strip()
secret = input("Meta App Secret: ").strip()
short = input("Short-lived user token from Graph API Explorer: ").strip()
V = "https://graph.facebook.com/v25.0"

r = requests.get(f"{V}/oauth/access_token", params={
    "grant_type": "fb_exchange_token", "client_id": app_id,
    "client_secret": secret, "fb_exchange_token": short}).json()
if "access_token" not in r:
    raise SystemExit(r)
pages = requests.get(f"{V}/me/accounts", params={"access_token": r["access_token"]}).json()
for p in pages.get("data", []):
    info = requests.get(f"{V}/{p['id']}", params={
        "fields": "instagram_business_account", "access_token": p["access_token"]}).json()
    ig = info.get("instagram_business_account", {}).get("id")
    print(f"\nPage: {p['name']}")
    if ig:
        print(f"IG_USER_ID={ig}\nIG_ACCESS_TOKEN={p['access_token']}")
    else:
        print("No Instagram account linked to this page.")
