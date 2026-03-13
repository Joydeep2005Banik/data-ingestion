

import json


def serialize_message(message: dict) -> bytes:
   
    return json.dumps(message, ensure_ascii=True).encode("utf-8")