import json

import wit
from componentize_py_types import Err
from session import Session

session = Session()


def get():
    try:
        return json.loads(wit.get())
    except Err as error:
        return error.value


@wit.guest
class Worker:
    def invoke(self, input: bytes) -> bytes:
        return session.invoke(input, get)
