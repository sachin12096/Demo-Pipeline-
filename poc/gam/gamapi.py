from pathlib import Path
from google_auth_oauthlib.flow import InstalledAppFlow

SCOPES = ['https://www.googleapis.com/auth/admanager']

# Resolve client_secret.json in the same folder as this script
CLIENT_SECRET = Path(__file__).with_name('client_secret.json')
if not CLIENT_SECRET.exists():
    raise FileNotFoundError(f"Could not find: {CLIENT_SECRET}")

flow = InstalledAppFlow.from_client_secrets_file(str(CLIENT_SECRET), scopes=SCOPES)

# Preferred on Windows: opens a browser and captures the redirect on localhost
creds = flow.run_local_server(host='localhost', port=0, prompt='consent')

print("\n✅ SUCCESS: tokens generated.")
print("Access Token:", creds.token)
print("Refresh Token:", creds.refresh_token)

with open(Path(__file__).with_name("gam_tokens.txt"), "w") as f:
    f.write(f"access_token={creds.token}\nrefresh_token={creds.refresh_token}\n")
