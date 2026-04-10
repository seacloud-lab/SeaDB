import jwt
import time
import requests

# usage:
# checkout and modify URL and SECRET
URL = "http://127.0.0.1:8888/api/v1/metabase"
SECRET = "M@O8VWUb81YvmtWLHGB2I_V7di5-@0p(MF*GrE!sIws23F"

def gen_token(key:str, dtable_uuid:str, is_admin = False)-> str:
    msg = {
        "exp":int(time.time()+300),
        "dtable_uuid": dtable_uuid,
        "username":"test@auth.local",
        "is_db_admin":is_admin,
        "permission": "rw"
    }
    token = jwt.encode(payload=msg, key=key, algorithm='HS256')
    if isinstance(token, bytes):
        token = token.decode('utf-8')
    return token

if __name__ == "__main__":
    token = gen_token(SECRET, "", True)
    headers = {
        "Authorization": f"Token {token}",
        "Content-Type": "application/json"
    }

    resp = requests.post(url=URL, headers=headers)
    resp.raise_for_status()
    print("Response Status:", resp.status_code)
    print("Response Body:", resp.text)
