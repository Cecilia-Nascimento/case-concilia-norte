import os

import psycopg
from dotenv import load_dotenv

load_dotenv()  # lê o .env, sem sobrescrever variáveis que já existam no ambiente


def conectar_origem():
    return psycopg.connect(
        host=os.environ["ORIGEM_HOST"],
        port=os.environ["ORIGEM_PORT"],
        dbname=os.environ["ORIGEM_DB"],
        user=os.environ["ORIGEM_USER"],
        password=os.environ["ORIGEM_PASSWORD"],
        connect_timeout=10,
    )