#!/usr/bin/env python3
"""Copia os bancos SQLite deste computador (carteirada.db e bolsa.db) para o Postgres.

Uso: CARTEIRADA_PG_URL=postgresql://... python3 ferramentas/copiar_para_postgres.py [pasta] [--substituir]
"""
import os
import sqlite3
import sys
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ / "src"))

import banco  # noqa: E402
import bolsa_historica  # noqa: E402
import opcoes  # noqa: E402
from db import init_db  # noqa: E402

LOTE = 20000


def copiar(origem: Path, substituir: bool) -> None:
    de = sqlite3.connect(origem)   # mode=ro não abre banco em WAL depois que o app fecha
    de.execute("PRAGMA query_only = ON")
    para = banco.Connection(os.path.join(banco.PASTA_DADOS, origem.name))
    tabelas = de.execute("SELECT name, sql FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'").fetchall()
    for _, sql in tabelas:
        para.execute(sql.replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1) if "IF NOT EXISTS" not in sql.upper() else sql)
    if origem.name == "carteirada.db" and not substituir and para.execute("SELECT 1 FROM ativos WHERE COALESCE(exemplo, 0) = 0 LIMIT 1").fetchone():
        sys.exit("O Postgres já tem uma carteira. Use --substituir para trocar pela deste computador.")
    para.execute("TRUNCATE " + ", ".join(t for t, _ in tabelas) + " RESTART IDENTITY CASCADE")
    # quem é referenciado por chave estrangeira entra antes
    tabelas.sort(key=lambda t: "REFERENCES" in t[1].upper())
    for nome, _ in tabelas:
        inicio, cur, n = time.time(), de.execute(f"SELECT * FROM {nome}"), 0
        cols = [d[0] for d in cur.description]
        sql = f"INSERT INTO {nome} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})"
        while linhas := cur.fetchmany(LOTE):
            para.executemany(sql, linhas)
            para.commit()
            n += len(linhas)
        para._carregar()
        ident = para._esq.tabela(nome)["identidade"]
        if n and ident:
            para.execute(f"SELECT setval(pg_get_serial_sequence('{nome}', '{ident}'), (SELECT MAX({ident}) FROM {nome}))")
        if n:
            print(f"{nome}: {n} linhas em {time.time() - inicio:.1f} s", flush=True)
    para.close()


if __name__ == "__main__":
    if not banco.POSTGRES:
        sys.exit("Defina CARTEIRADA_PG_URL.")
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    pasta = Path(args[0]) if args else RAIZ / "data"
    init_db(popular_exemplos=False)
    bolsa_historica.conectar().close()
    opcoes._conectar().close()
    for arquivo in ("carteirada.db", "bolsa.db"):
        if (pasta / arquivo).is_file():
            copiar(pasta / arquivo, "--substituir" in sys.argv)
