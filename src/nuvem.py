"""O Carteirada na Vercel: sem processo sempre ligado, sem disco permanente e com várias instâncias."""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import threading
import time
from urllib.parse import urlparse

import app
import banco
import bolsa_historica
import opcoes
import pregao_ao_vivo
import vivo
from bolsa_historica import SINCRONIZADOR as BOLSA
from pregao_ao_vivo import MONITOR as PREGAO
from db import conectar, get_config, init_db, set_config
from rotinas import FREQUENCIAS_PADRAO_SEG, ROTINAS

LIMITE_S = 300          # duração máxima de uma função no plano Hobby
PRAZO_STREAM_S = 270    # o EventSource do navegador reconecta sozinho
PRAZO_TRABALHO_S = 200  # depois disso não começa outra rotina
PESADAS = ("memoria_mercado", "historicos", "fundamentos", "balancos_cvm", "opcoes", "proventos")
LEVES = tuple(n for n in FREQUENCIAS_PADRAO_SEG if n not in PESADAS)
INTERVALO_MIN_LEVE_S = 60
INTERVALO_PESADA_S = 20 * 3600


def _preparar_banco() -> None:
    """Cria e migra as tabelas uma vez por deploy: repetir a cada partida custa segundos, e duas partidas juntas colidem."""
    versao = os.environ.get("VERCEL_DEPLOYMENT_ID") or "local"

    def pronto() -> bool:
        try:
            return get_config("nuvem_deploy", "") == versao
        except Exception:
            return False
    if versao != "local" and pronto():
        return
    with banco.trava("preparar", esperar=True):
        if versao == "local" or not pronto():
            init_db()
            bolsa_historica.conectar().close()
            opcoes._conectar().close()
            pregao_ao_vivo.garantir_tabelas()
            set_config("nuvem_deploy", versao)


def preparar() -> None:
    _preparar_banco()
    app.PRAZO_STREAM_S = PRAZO_STREAM_S
    app.ESQUEMA = "https"
    for nome in ("CARTEIRADA_DOMINIO", "VERCEL_URL", "VERCEL_BRANCH_URL", "VERCEL_PROJECT_PRODUCTION_URL"):
        if os.environ.get(nome):
            app.HOSTS_ACEITOS.add(os.environ[nome].strip().lower())
    if not ROTINAS.precisa_bootstrap():
        ROTINAS._bootstrap.update(status="concluido", progresso_pct=100, etapa_atual="Base pronta")


# ------------------------------------------------------------------ rotinas
def _tentativas() -> dict[str, float]:
    with conectar() as c:
        return {r[0][len("nuvem_"):]: float(r[1]) for r in c.execute("SELECT chave, valor FROM config WHERE chave LIKE 'nuvem_%' AND chave != 'nuvem_deploy'")}


def _marcar(nome: str) -> None:
    with conectar() as c:
        c.execute("INSERT OR REPLACE INTO config (chave, valor) VALUES (?, ?)", ("nuvem_" + nome, f"{time.time():.0f}"))


def rodar_devidas(nomes, intervalo, prazo_s: float = PRAZO_TRABALHO_S) -> dict:
    """Roda o que venceu, a mais atrasada primeiro. A hora fica gravada antes de rodar: rotina que a Vercel cortou no
    limite de tempo vai para o fim da fila em vez de travar as outras."""
    inicio, feitas = time.monotonic(), {}
    with banco.trava("rotinas:" + nomes[0]) as minha:
        if not minha:
            return {"ocupado": True}
        antes = _tentativas()
        for nome in sorted(nomes, key=lambda n: antes.get(n, 0)):
            if time.monotonic() - inicio > prazo_s:
                break
            if time.time() - antes.get(nome, 0) < intervalo(nome):
                continue
            _marcar(nome)
            r = ROTINAS.executar_processo(nome)
            feitas[nome] = "ok" if r.get("ok") else r.get("erro") or r.get("status")
    return feitas


def rodar_leves(prazo_s: float = PRAZO_TRABALHO_S) -> dict:
    return rodar_devidas(LEVES, lambda n: max(INTERVALO_MIN_LEVE_S, FREQUENCIAS_PADRAO_SEG[n]), prazo_s)


def rodar_pesadas() -> dict:
    if ROTINAS.precisa_bootstrap():
        with banco.trava("bootstrap") as minha:
            if not minha:
                return {"ocupado": True}
            r = ROTINAS.executar_bootstrap()
            return {"bootstrap": r["status"], "erros": r["erros"]}
    return rodar_devidas(PESADAS, lambda n: INTERVALO_PESADA_S)


def rodar_bolsa(prazo_s: float = 270) -> dict:
    """Pregões novos, proventos e conferências. Cada etapa grava o que já fez: a próxima execução continua dali."""
    with banco.trava("bolsa") as minha:
        if not minha:
            return {"ocupado": True}
        BOLSA._parar.clear()
        relogio = threading.Timer(prazo_s, BOLSA._parar.set)
        relogio.daemon = True
        relogio.start()
        try:
            BOLSA._rodar()
        finally:
            relogio.cancel()
        if not BOLSA._parar.is_set():
            from dados import completar_carteira_com_pregao_oficial
            completar_carteira_com_pregao_oficial()
        vivo.envelhecer()
    return {"fase": BOLSA.estado.get("fase"), "erro": BOLSA.estado.get("erro"), "terminou": not BOLSA._parar.is_set()}


def _disparar_bolsa() -> bool:
    threading.Thread(target=rodar_bolsa, name="nuvem-bolsa", daemon=True).start()
    return True


BOLSA.iniciar = _disparar_bolsa


# ------------------------------------------------------------------ servidor
def _tarefas() -> set:
    """Threads de trabalho do app, sem os laços permanentes nem as threads do servidor da Vercel."""
    return {t for t in threading.enumerate()
            if t.daemon and t.is_alive() and not t.name.startswith("carteirada-")
            and (t.name.startswith(("vivo-", "nuvem-", "itr-", "ranking-")) or
                 any(n in t.name for n in ("(executar_bootstrap)", "(atualizar_ranking)", "(_bg)", "(<lambda>)")))}


class Handler(app.Handler):
    def _enviar(self, data: bytes, tipo: str, code=200, marca: str = "") -> None:
        if marca and self.headers.get("If-None-Match") == marca:
            self.send_response(304)
            self.send_header("ETag", marca)
            self.end_headers()
            return
        # a Vercel recusa resposta acima de 4,5 MB; o /api/estado passa disso sem compressão
        comprime = len(data) > 1024 and "gzip" in self.headers.get("Accept-Encoding", "") and not tipo.startswith("image/p")
        if comprime:
            data = gzip.compress(data, 5)
        self.send_response(code)
        self.send_header("Content-Type", tipo)
        if comprime:
            self.send_header("Content-Encoding", "gzip")
        if marca:
            self.send_header("ETag", marca)
        self.send_header("Cache-Control", "private, no-cache")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _send_json(self, obj, code=200):
        self._enviar(json.dumps(obj, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8", code)

    def _send_bytes(self, data: bytes, code=200):
        self._enviar(data, "application/json; charset=utf-8", code)

    def _send_file(self, path, ctype):
        if not os.path.isfile(path):
            self.send_error(404)
            return
        with open(path, "rb") as f:
            data = f.read()
        # no pacote da Vercel todo arquivo tem a mesma data: a marca vem do conteúdo
        self._enviar(data, ctype, marca=f'"{hashlib.sha1(data).hexdigest()[:20]}"')

    def _pregao_stream(self, qs):
        # com a página aberta a função fica viva: as rotinas leves rodam aqui, no ritmo do app local
        fim = threading.Event()

        def manter():
            while not fim.is_set():
                try:
                    rodar_leves(prazo_s=60)
                except Exception as e:
                    print("rotinas:", e, flush=True)
                fim.wait(20)
        trabalho = threading.Thread(target=manter, name="carteirada-manter", daemon=True)
        trabalho.start()
        try:
            super()._pregao_stream(qs)
        finally:
            self.close_connection = True   # o keep-alive do cabeçalho deixaria a função presa até o corte dos 300 s
            fim.set()
            monitor = PREGAO._thread
            if monitor and not PREGAO._ouvintes:
                PREGAO.parar()
                monitor.join(10)
                if PREGAO._ouvintes:
                    PREGAO.iniciar()
            trabalho.join(15)

    def _com_tarefas(self, fn) -> None:
        inicio, antes = time.monotonic(), _tarefas()
        fn()
        self.wfile.flush()
        # depois da resposta a instância pode congelar: segura a função até o trabalho iniciado aqui terminar
        for t in _tarefas() - antes:
            t.join(max(0.0, LIMITE_S - 15 - (time.monotonic() - inicio)))

    def do_GET(self):
        self._com_tarefas(super().do_GET)

    def _mudar(self, fn) -> None:
        caminho = urlparse(self.path).path
        if caminho.startswith("/api/widget/"):
            return self._send_json({"ok": False, "erro": "O widget só pode ser instalado pelo Carteirada do computador."})
        self._com_tarefas(fn)
        if caminho not in self.SO_LEITURA:
            vivo.invalidar()   # outra instância pode ter recalculado antes de esta gravação terminar

    def do_POST(self):
        self._mudar(super().do_POST)

    def do_DELETE(self):
        self._mudar(super().do_DELETE)


class Agendada(app.BaseHTTPRequestHandler):
    """Função sem endereço público: só o agendador da Vercel chama."""
    trabalho = staticmethod(lambda: {})

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        try:
            code, r = 200, type(self).trabalho()
        except Exception as e:
            code, r = 500, {"erro": str(e)[:300]}
        print(json.dumps(r, ensure_ascii=False, default=str), flush=True)
        self.send_response(code)
        self.end_headers()
