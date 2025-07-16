import jwt
import requests
import time

# usage:
# checkout and modify SECRET and base_uuid
base_uuid = "6588e21c-e4b9-47b1-b7ee-73a2fadd07e7"
SECRET = "M@O8VWUb81YvmtWLHGB2I_V7di5-@0p(MF*GrE!sIws23F"

test_sql = "select * from Table1"
query_url = "http://127.0.0.1:7777/api/v1/query/{uuid}".format(uuid=base_uuid)
get_metadata_url = "http://127.0.0.1:7777/api/v1/metadata/{uuid}".format(uuid=base_uuid)

query_data = {
    "sql":"",
    "parameters":None,
    "convert_keys":False
}

def gen_token(key:str, dtable_uuid:str, is_admin = False)-> str:
    msg = {
        "exp":int(time.time()+300),
        "dtable_uuid": dtable_uuid,
        "username":"test@auth.local",
        "is_db_admin":is_admin,
        "permission": "rw"
    }
    token = jwt.encode(payload=msg,key=key,algorithm='HS256')
    return token

def request_dtable_db(method:str, token:str, url:str, sql = ""):
    headers = { 
        "Authorization": "Token " + token,
        }
    if method == "get":
        resp = requests.get(url=url, headers = headers)
    else:
        query_data["sql"] = sql
        resp = requests.post(url=url, headers = headers, json=query_data)

    print(resp.text)

if __name__ == "__main__":
    token = gen_token(SECRET, base_uuid, False)
    request_dtable_db("get", token, get_metadata_url)

    token = gen_token(SECRET, base_uuid, True)
    request_dtable_db("post", token, query_url, test_sql)

