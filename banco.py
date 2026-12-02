"""
Acesso ao banco (Neon/PostgreSQL) com controle de LOTES.

Cada ingestão vira um lote. Tudo o que o lote inseriu fica registrado em `ingestao_registro`,
e é isso que permite REVERTER: apagar exatamente as linhas que aquele lote adicionou
(e devolver o `qtd_ev` dos prospects antigos ao valor anterior).

As tabelas de controle (ingestao_*) são criadas automaticamente e não interferem no painel.
"""
from __future__ import annotations

import json
import secrets
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from functools import lru_cache

import pandas as pd

from etl import COLUNAS, PK, TABELAS, Plano, Referencia

BR = timezone(timedelta(hours=-3))


class ErroIngestao(Exception):
    pass


def agora() -> str:
    return datetime.now(BR).strftime("%Y-%m-%d %H:%M:%S")


class Banco:
    prefixo = ""

    # ---- a ser implementado pelos drivers ----
    def transacao(self):
        raise NotImplementedError

    def colunas(self, c, tabela) -> set:
        raise NotImplementedError

    # ---- comum ----
    def p(self, tabela):
        return f"{self.prefixo}{tabela}"

    def testar(self):
        with self.transacao() as c:
            c.ex("SELECT 1 AS ok")

    def garantir_log(self, c):
        c.ex(f"""CREATE TABLE IF NOT EXISTS {self.p('ingestao_lote')} (
                 id_lote TEXT PRIMARY KEY, criado_em TEXT, descricao TEXT, arquivos TEXT,
                 status TEXT, revertido_em TEXT, resumo TEXT)""")
        c.ex(f"""CREATE TABLE IF NOT EXISTS {self.p('ingestao_registro')} (
                 id_lote TEXT, tabela TEXT, pk BIGINT)""")
        c.ex(f"CREATE INDEX IF NOT EXISTS ix_ingestao_registro_lote ON {self.p('ingestao_registro')} (id_lote)")
        c.ex(f"""CREATE TABLE IF NOT EXISTS {self.p('ingestao_ajuste')} (
                 id_lote TEXT, tabela TEXT, pk BIGINT, coluna TEXT, valor_anterior TEXT)""")

    def _inserir(self, c, tabela_completa, cols, linhas):
        """INSERT em blocos (poucas idas ao servidor)."""
        por_bloco = max(1, 900 // len(cols))
        for i in range(0, len(linhas), por_bloco):
            params, valores = {}, []
            for j, l in enumerate(linhas[i:i + por_bloco]):
                ph = []
                for k, col in enumerate(cols):
                    params[f"p{j}_{k}"] = l.get(col)
                    ph.append(f":p{j}_{k}")
                valores.append("(" + ", ".join(ph) + ")")
            c.ex(f"INSERT INTO {tabela_completa} ({', '.join(cols)}) VALUES {', '.join(valores)}", params)

    @staticmethod
    def _em(ids):
        return ", ".join(str(int(x)) for x in ids)

    # ---- leitura da referência ----
    def referencia(self) -> Referencia:
        tb = {}
        with self.transacao() as c:
            for t in TABELAS:
                rows = c.ex(f"SELECT * FROM {self.p(t)}")
                tb[t] = pd.DataFrame(rows) if rows else pd.DataFrame(columns=COLUNAS[t])
        return Referencia.de_tabelas(tb)

    # ---- inserção ----
    def inserir_lote(self, plano: Plano, descricao: str = "", arquivos: list | None = None) -> str:
        if plano.total_prontas == 0:
            raise ErroIngestao("Não há linhas novas para inserir.")
        id_lote = datetime.now(BR).strftime("%Y%m%d-%H%M%S") + "-" + secrets.token_hex(2)
        resumo = {}
        try:
            with self.transacao() as c:
                self.garantir_log(c)
                # 1) o banco mudou desde a análise? (IDs já ocupados)
                for t in TABELAS:
                    res = plano.resultados.get(t)
                    if not res or not res.linhas:
                        continue
                    ids = [l[PK[t]] for l in res.linhas]
                    for i in range(0, len(ids), 500):
                        ocupados = c.ex(f"SELECT {PK[t]} AS id FROM {self.p(t)} WHERE {PK[t]} IN ({self._em(ids[i:i+500])})")
                        if ocupados:
                            raise ErroIngestao("O banco foi alterado depois da análise (alguns IDs já foram usados). "
                                               "Refaça a análise e tente de novo.")
                c.ex(f"INSERT INTO {self.p('ingestao_lote')} (id_lote, criado_em, descricao, arquivos, status, resumo) "
                     f"VALUES (:i, :c, :d, :a, 'ativo', '')",
                     {"i": id_lote, "c": agora(), "d": descricao or "", "a": ", ".join(arquivos or [])})
                # 2) insere na ordem das dependências e registra cada linha
                for t in TABELAS:
                    res = plano.resultados.get(t)
                    if not res or not res.linhas:
                        continue
                    cols = [x for x in COLUNAS[t] if x in self.colunas(c, t)]
                    self._inserir(c, self.p(t), cols, res.linhas)
                    self._inserir(c, self.p("ingestao_registro"), ["id_lote", "tabela", "pk"],
                                  [{"id_lote": id_lote, "tabela": t, "pk": l[PK[t]]} for l in res.linhas])
                    resumo[t] = len(res.linhas)
                # 3) qtd_ev dos prospects que já existiam (guardando o valor anterior p/ reversão)
                if plano.ajustes_qtd_ev:
                    ids = list(plano.ajustes_qtd_ev)
                    atuais = {}
                    for i in range(0, len(ids), 500):
                        for r in c.ex(f"SELECT id_prospect AS id, qtd_ev AS q FROM {self.p('prospect')} "
                                      f"WHERE id_prospect IN ({self._em(ids[i:i+500])})"):
                            atuais[int(r["id"])] = r["q"]
                    ajustes = []
                    for pid, n in plano.ajustes_qtd_ev.items():
                        antes = atuais.get(pid)
                        ajustes.append({"id_lote": id_lote, "tabela": "prospect", "pk": pid, "coluna": "qtd_ev",
                                        "valor_anterior": "" if antes is None else str(int(antes))})
                        c.ex(f"UPDATE {self.p('prospect')} SET qtd_ev = COALESCE(qtd_ev, 0) + :n WHERE id_prospect = :i",
                             {"n": int(n), "i": int(pid)})
                    self._inserir(c, self.p("ingestao_ajuste"),
                                  ["id_lote", "tabela", "pk", "coluna", "valor_anterior"], ajustes)
                    resumo["qtd_ev_ajustados"] = len(ajustes)
                c.ex(f"UPDATE {self.p('ingestao_lote')} SET resumo = :r WHERE id_lote = :i",
                     {"r": json.dumps(resumo), "i": id_lote})
        except ErroIngestao:
            raise
        except Exception as e:   # rollback automático: nada foi gravado
            raise ErroIngestao(f"Falha ao gravar no banco (nada foi inserido): {e}") from e
        return id_lote

    # ---- histórico / reversão ----
    def listar_lotes(self) -> pd.DataFrame:
        with self.transacao() as c:
            self.garantir_log(c)
            lotes = c.ex(f"SELECT * FROM {self.p('ingestao_lote')} ORDER BY criado_em DESC")
        cols = ["id_lote", "criado_em", "descricao", "arquivos", "status", "revertido_em", "resumo"]
        return pd.DataFrame(lotes, columns=cols) if lotes else pd.DataFrame(columns=cols)

    def contagem_lote(self, id_lote) -> dict:
        with self.transacao() as c:
            rows = c.ex(f"SELECT tabela AS t, COUNT(*) AS n FROM {self.p('ingestao_registro')} "
                        f"WHERE id_lote = :l GROUP BY tabela", {"l": id_lote})
        return {r["t"]: int(r["n"]) for r in rows}

    def impacto_reversao(self, id_lote) -> dict:
        """O que será apagado e o que MAIS seria afetado (eventos de outros lotes ligados a prospects deste lote)."""
        out = {"apagar": self.contagem_lote(id_lote), "eventos_de_outros": 0, "eventos_perdem_vinculo": 0}
        sub = lambda t: (f"SELECT pk FROM {self.p('ingestao_registro')} WHERE id_lote = :l AND tabela = '{t}'")
        with self.transacao() as c:
            r = c.ex(f"SELECT COUNT(*) AS n FROM {self.p('evento')} WHERE fk_prospect IN ({sub('prospect')}) "
                     f"AND id_evento NOT IN ({sub('evento')})", {"l": id_lote})
            out["eventos_de_outros"] = int(r[0]["n"])
            perdem = 0
            for t, fk in (("vendedor", "fk_vendedor"), ("cardapio", "fk_cardapio"), ("tema", "fk_tema")):
                r = c.ex(f"SELECT COUNT(*) AS n FROM {self.p('evento')} WHERE {fk} IN ({sub(t)}) "
                         f"AND id_evento NOT IN ({sub('evento')})", {"l": id_lote})
                perdem += int(r[0]["n"])
            out["eventos_perdem_vinculo"] = perdem
        return out

    def reverter_lote(self, id_lote) -> dict:
        apagadas = {}
        try:
            with self.transacao() as c:
                self.garantir_log(c)
                lote = c.ex(f"SELECT status FROM {self.p('ingestao_lote')} WHERE id_lote = :l", {"l": id_lote})
                if not lote:
                    raise ErroIngestao("Lote não encontrado.")
                if lote[0]["status"] != "ativo":
                    raise ErroIngestao("Este lote já foi revertido.")
                for t in reversed(TABELAS):     # eventos primeiro, depois prospects, vendedores, cardápios, temas
                    alvo = (f"SELECT pk FROM {self.p('ingestao_registro')} WHERE id_lote = :l AND tabela = '{t}'")
                    n = c.ex(f"SELECT COUNT(*) AS n FROM {self.p(t)} WHERE {PK[t]} IN ({alvo})", {"l": id_lote})
                    apagadas[t] = int(n[0]["n"])
                    c.ex(f"DELETE FROM {self.p(t)} WHERE {PK[t]} IN ({alvo})", {"l": id_lote})
                for a in c.ex(f"SELECT pk, coluna, valor_anterior FROM {self.p('ingestao_ajuste')} WHERE id_lote = :l",
                              {"l": id_lote}):
                    v = a["valor_anterior"]
                    c.ex(f"UPDATE {self.p('prospect')} SET {a['coluna']} = :v WHERE id_prospect = :i",
                         {"v": int(v) if v not in (None, "") else None, "i": int(a["pk"])})
                c.ex(f"UPDATE {self.p('ingestao_lote')} SET status = 'revertido', revertido_em = :t WHERE id_lote = :l",
                     {"t": agora(), "l": id_lote})
        except ErroIngestao:
            raise
        except Exception as e:
            raise ErroIngestao(f"Falha ao reverter (nada foi alterado): {e}") from e
        return apagadas


# ----------------------------------------------------------------------------
# Driver PostgreSQL / Neon
# ----------------------------------------------------------------------------
@lru_cache(maxsize=2)
def _engine(url: str):
    from sqlalchemy import create_engine
    url = url.split("?")[0]
    if url.startswith("postgres://"):
        url = url.replace("postgres://", "postgresql+pg8000://", 1)
    elif url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+pg8000://", 1)
    return create_engine(url, connect_args={"ssl_context": True}, pool_pre_ping=True, pool_recycle=240)


class _ConnSA:
    def __init__(self, c):
        self.c = c

    def ex(self, sql, params=None):
        from sqlalchemy import text
        r = self.c.execute(text(sql), params or {})
        return [dict(x._mapping) for x in r] if r.returns_rows else []


class BancoPG(Banco):
    prefixo = "public."

    def __init__(self, url: str):
        self.engine = _engine(url)

    @contextmanager
    def transacao(self):
        with self.engine.begin() as c:     # commit ao sair; rollback se der erro
            yield _ConnSA(c)

    def colunas(self, c, tabela) -> set:
        rows = c.ex("SELECT column_name AS n FROM information_schema.columns "
                    "WHERE table_schema = 'public' AND table_name = :t", {"t": tabela})
        return {r["n"] for r in rows}


# ----------------------------------------------------------------------------
# Driver SQLite (apenas para testes automatizados)
# ----------------------------------------------------------------------------
class _ConnSQ:
    def __init__(self, cx):
        self.cx = cx

    def ex(self, sql, params=None):
        cur = self.cx.execute(sql, params or {})
        return [dict(r) for r in cur.fetchall()] if cur.description else []


class BancoSQLite(Banco):
    prefixo = ""

    def __init__(self, caminho: str):
        self.caminho = caminho

    @contextmanager
    def transacao(self):
        import sqlite3
        cx = sqlite3.connect(self.caminho)
        cx.row_factory = sqlite3.Row
        cx.execute("PRAGMA foreign_keys = ON")
        try:
            yield _ConnSQ(cx)
            cx.commit()
        except Exception:
            cx.rollback()
            raise
        finally:
            cx.close()

    def colunas(self, c, tabela) -> set:
        return {r["name"] for r in c.ex(f"PRAGMA table_info({tabela})")}
