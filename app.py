import hashlib
import json
import os

import pandas as pd
import streamlit as st

from banco import BancoPG, BancoSQLite, ErroIngestao
from etl import (COLUNAS, ROTULOS, TABELAS, Plano, analisar, preparar_arquivo)

# ----------------------------------------------------------------------------
# Paleta Ulabum (a mesma do painel)
# ----------------------------------------------------------------------------
BASE, MID, DARK, G900, G50, LIGHT = "#c6cf9f", "#abb86f", "#859442", "#545e26", "#eaedd8", "#e4e8d1"
ORANGE, YELLOW, BG, BORDER, MUTED, TEXT = "#F26B1D", "#F4C430", "#FAF8F2", "#E5E7EB", "#6B7280", "#111827"

st.set_page_config(page_title="Ulabum — Central de Ingestão de Dados", page_icon="📥", layout="wide",
                   initial_sidebar_state="collapsed")

st.markdown(f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');
html, body, [class*="css"], .stApp {{ font-family:'Inter',sans-serif !important; color:{TEXT}; }}
.stApp {{ background:{BG}; }}
#MainMenu, footer, header[data-testid="stHeader"], [data-testid="stToolbar"] {{ display:none !important; }}
.block-container {{ max-width:1240px; padding-top:1.5rem !important; padding-bottom:3rem !important; }}

/* cabeçalho */
.hdr {{ background:linear-gradient(120deg,{G900} 0%,{DARK} 45%,{BASE} 100%); border-radius:16px; padding:22px 28px;
  display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:16px;
  box-shadow:0 2px 8px rgba(84,94,38,.18); }}
.brand {{ display:flex; align-items:center; gap:16px; }}
.brand-icon {{ width:54px; height:54px; border-radius:50%; background:#fff; display:flex; align-items:center;
  justify-content:center; font-size:26px; box-shadow:0 2px 6px rgba(0,0,0,.15); }}
.brand-sub {{ font-size:13px; color:rgba(255,255,255,.88); font-weight:500; }}
.brand-title {{ font-size:28px; font-weight:800; letter-spacing:-.5px; color:#fff; line-height:1.15; }}
.pill {{ background:rgba(255,255,255,.95); color:{G900}; padding:9px 18px; border-radius:999px; font-size:13px;
  font-weight:700; white-space:nowrap; }}

/* cartões */
[class*="st-key-card_"] {{ background:#fff; border:1px solid {BORDER}; border-radius:16px; padding:22px;
  box-shadow:0 1px 2px rgba(0,0,0,.03); }}
.sec-title {{ font-size:16px; font-weight:700; margin-bottom:2px; }}
.sec-sub {{ font-size:12.5px; color:{MUTED}; margin-bottom:14px; }}
.passo {{ display:inline-flex; width:24px; height:24px; border-radius:50%; background:{DARK}; color:#fff;
  align-items:center; justify-content:center; font-size:12px; font-weight:700; margin-right:8px; }}

/* indicadores */
.kpi {{ position:relative; overflow:hidden; background:#fff; border:1px solid {BORDER}; border-radius:16px;
  padding:18px 20px; box-shadow:0 1px 2px rgba(0,0,0,.03); }}
.kpi-bar {{ position:absolute; top:0; left:20px; right:20px; height:4px; border-radius:0 0 4px 4px; }}
.kpi-t {{ font-size:13px; color:{MUTED}; font-weight:500; margin-top:4px; }}
.kpi-v {{ font-size:30px; font-weight:800; letter-spacing:-1px; margin-top:4px; }}

/* botões, abas, expansores */
.stButton > button, .stDownloadButton > button {{ border-radius:999px; font-weight:600; border:1px solid {BORDER}; }}
.stButton > button:hover, .stDownloadButton > button:hover {{ border-color:{DARK}; color:{G900}; }}
.stButton > button[kind="primary"] {{ background:{DARK}; border-color:{DARK}; color:#fff; }}
.stButton > button[kind="primary"]:hover {{ background:{G900}; border-color:{G900}; color:#fff; }}
.stButton > button[kind="primary"]:disabled {{ background:{LIGHT}; border-color:{LIGHT}; color:{MUTED}; }}
.st-key-btn_reverter button {{ background:{ORANGE} !important; border-color:{ORANGE} !important; color:#fff !important; }}
.st-key-btn_reverter button:disabled {{ background:#f6d9c9 !important; border-color:#f6d9c9 !important; color:{MUTED} !important; }}
button[data-baseweb="tab"] {{ font-weight:600; }}
button[data-baseweb="tab"][aria-selected="true"] {{ color:{G900}; }}
div[data-baseweb="tab-highlight"] {{ background-color:{DARK} !important; }}
[data-testid="stExpander"] {{ border:1px solid {BORDER}; border-radius:12px; background:#fff; }}
[data-testid="stFileUploaderDropzone"] {{ background:{G50}; border:1.5px dashed {MID}; border-radius:14px; }}
</style>
""", unsafe_allow_html=True)


# ----------------------------------------------------------------------------
# Utilidades
# ----------------------------------------------------------------------------
def H(s: str) -> str:
    return "".join(l.strip() for l in s.splitlines())


def mostrar(s: str):
    st.markdown(H(s), unsafe_allow_html=True)


def secret(chave):
    try:
        return st.secrets[chave]
    except Exception:
        return os.environ.get(chave)


def card(chave, passo, titulo, sub=""):
    c = st.container(key=f"card_{chave}")
    badge = f'<span class="passo">{passo}</span>' if passo else ""
    c.markdown(H(f'<div class="sec-title">{badge}{titulo}</div><div class="sec-sub">{sub}</div>'), unsafe_allow_html=True)
    return c


def kpi(cor, titulo, valor):
    return (f'<div class="kpi"><div class="kpi-bar" style="background:{cor}"></div>'
            f'<div class="kpi-t">{titulo}</div><div class="kpi-v">{valor}</div></div>')


def csv_bytes(df: pd.DataFrame) -> bytes:
    return ("\ufeff" + df.to_csv(index=False, sep=";")).encode("utf-8")


def fmt(n):
    return f"{int(n):,}".replace(",", ".")


# ----------------------------------------------------------------------------
# Senha opcional
# ----------------------------------------------------------------------------
senha = secret("APP_PASSWORD")
if senha and not st.session_state.get("ok"):
    st.markdown("### 📥 Central de Ingestão de Dados — Casa de Festas Ulabum")
    digitada = st.text_input("Senha de acesso", type="password")
    if digitada:
        if digitada == senha:
            st.session_state["ok"] = True
            st.rerun()
        else:
            st.error("Senha incorreta.")
    st.stop()


# ----------------------------------------------------------------------------
# Conexão
# ----------------------------------------------------------------------------
def obter_banco():
    treino = secret("INGESTAO_SQLITE")
    if treino:
        return BancoSQLite(treino), "treino"
    url = secret("DATABASE_URL")
    if url:
        return BancoPG(url), "neon"
    return None, "simulacao"


banco, modo = obter_banco()
erro_conexao = None
if banco is not None:
    try:
        banco.testar()
    except Exception as e:                       # noqa: BLE001
        erro_conexao, banco = str(e), None

rotulo_modo = {"neon": "● Conectado ao Neon", "treino": "● Modo treino (banco local)",
               "simulacao": "● Modo simulação (sem banco)"}[modo if banco or modo == "simulacao" else "simulacao"]
if erro_conexao:
    rotulo_modo = "● Sem conexão com o banco"

mostrar(f"""<div class="hdr"><div class="brand"><div class="brand-icon">📥</div><div>
  <div class="brand-sub">Casa de Festas Ulabum</div><div class="brand-title">Central de Ingestão de Dados</div></div></div>
  <span class="pill">{rotulo_modo}</span></div>""")
if erro_conexao:
    st.error(f"Não foi possível conectar ao banco: {erro_conexao}")
elif banco is None:
    st.info("Sem `DATABASE_URL` configurada: você pode analisar e baixar os relatórios, mas não inserir. "
            "Configure a URL do Neon para liberar a inserção.")

aba_nova, aba_hist, aba_ajuda = st.tabs(["📥 Nova ingestão", "↩️ Histórico e reversão", "ℹ️ Como funciona"])

# ============================================================================
# ABA 1 — NOVA INGESTÃO
# ============================================================================
with aba_nova:
    with card("envio", "1", "Envie os arquivos CSV",
              "Pode enviar vários de uma vez (cardápios, temas, vendedores, prospects, eventos). "
              "O app descobre a tabela de cada arquivo e entende CSV do Excel (; e acentos)."):
        arquivos = st.file_uploader("Arquivos CSV", type=["csv"], accept_multiple_files=True,
                                    label_visibility="collapsed", key="uploader")
        escolhas = {}
        if arquivos:
            opcoes = ["(detectar automaticamente)"] + [ROTULOS[t] for t in TABELAS]
            for f in arquivos:
                tab_auto, _, info_auto = preparar_arquivo(f.getvalue(), f.name)
                c1, c2, c3 = st.columns([3, 2, 4], vertical_alignment="center")
                c1.markdown(f"**{f.name}**")
                escolha = c2.selectbox("Tabela", opcoes, key=f"tab_{f.name}", label_visibility="collapsed")
                escolhas[f.name] = None if escolha == opcoes[0] else TABELAS[opcoes.index(escolha) - 1]
                detectada = ROTULOS.get(tab_auto, "não identificada")
                c3.caption(f"Detectado: **{detectada}** · {info_auto.get('encoding', '')} · separador "
                           f"'{info_auto.get('delimitador', ',')}'" +
                           (f" · {info_auto['reparadas']} linha(s) com vírgula no endereço reparadas"
                            if info_auto.get("reparadas") else ""))
        o1, o2 = st.columns([2, 3])
        ignorar_dup = o1.checkbox("Ignorar registros que já existem (duplicados)", value=True, key="ignorar_dup",
                                  help="Ex.: o mesmo prospect (mesmo nome + e-mail/telefone/nascimento) ou o mesmo evento.")
        descricao = o2.text_input("Descrição deste lote (opcional)", placeholder="Ex.: Leads de novembro/2026",
                                  key="descricao")
        analisar_clicado = st.button("🔍 Analisar arquivos", type="primary", disabled=not arquivos, key="btn_analisar")

    assinatura = None
    if arquivos:
        h = hashlib.md5()
        for f in arquivos:
            h.update(f.name.encode()), h.update(f.getvalue())
        h.update(str((sorted(escolhas.items(), key=str), ignorar_dup)).encode())
        assinatura = h.hexdigest()

    if analisar_clicado and arquivos:
        with st.spinner("Lendo, limpando e validando…"):
            try:
                ref = banco.referencia() if banco else None
                from etl import Referencia
                ref = ref or Referencia.vazia()
                por_tabela, problemas = {}, []
                for f in arquivos:
                    tab, df, info = preparar_arquivo(f.getvalue(), f.name, escolhas.get(f.name))
                    if tab is None:
                        problemas.append(f"{f.name}: {info.get('erro', 'tabela não identificada')} — escolha a tabela no seletor.")
                        continue
                    if tab in por_tabela:     # dois arquivos da mesma tabela: junta
                        df = pd.concat([por_tabela[tab][0], df], ignore_index=True)
                        nome = por_tabela[tab][1] + " + " + f.name
                    else:
                        nome = f.name
                    por_tabela[tab] = (df, nome)
                st.session_state["problemas"] = problemas
                st.session_state["plano"] = analisar(por_tabela, ref, ignorar_dup) if por_tabela else None
                st.session_state["plano_assinatura"] = assinatura
                st.session_state["plano_modo"] = "simulacao" if not banco else modo
                st.session_state["plano_descricao"] = descricao
                st.session_state["plano_arquivos"] = [f.name for f in arquivos]
                st.session_state.pop("inserido", None)
            except Exception as e:          # noqa: BLE001
                st.error(f"Falha na análise: {e}")

    for p in st.session_state.get("problemas", []):
        st.warning(p)

    plano: Plano | None = st.session_state.get("plano")
    if plano is not None and st.session_state.get("plano_assinatura") != assinatura:
        st.info("Os arquivos ou opções mudaram desde a última análise. Clique em **Analisar arquivos** novamente.")
        plano = None

    # ------------------------------------------------------------------ resultado
    if plano is not None:
        oc = plano.ocorrencias_df()
        n_aviso = int((oc["nivel"] == "aviso").sum()) if len(oc) else 0
        n_corr = sum(r.linhas_corrigidas for r in plano.resultados.values())
        n_dup = sum(len(r.duplicadas) for r in plano.resultados.values())
        with card("resultado", "2", "Resultado da análise",
                  "Nada foi gravado ainda. Confira o que será inserido, o que foi corrigido e o que foi recusado."):
            k = st.columns(5)
            k[0].markdown(kpi(DARK, "Prontas para inserir", fmt(plano.total_prontas)), unsafe_allow_html=True)
            k[1].markdown(kpi(MID, "Linhas corrigidas", fmt(n_corr)), unsafe_allow_html=True)
            k[2].markdown(kpi(BASE, "Duplicadas (ignoradas)", fmt(n_dup)), unsafe_allow_html=True)
            k[3].markdown(kpi(ORANGE, "Rejeitadas", fmt(plano.total_rejeitadas)), unsafe_allow_html=True)
            k[4].markdown(kpi(YELLOW, "Avisos", fmt(n_aviso)), unsafe_allow_html=True)
            if plano.ajustes_qtd_ev:
                st.caption(f"ℹ️ {len(plano.ajustes_qtd_ev)} prospect(s) que já existem terão o `qtd_ev` atualizado "
                           "(o valor anterior é guardado e volta ao reverter).")
            st.write("")
            for t in TABELAS:
                r = plano.resultados.get(t)
                if r is None:
                    continue
                titulo = (f"{ROTULOS[t]} — {r.arquivo}  ·  {r.prontas} prontas · {r.linhas_corrigidas} corrigidas · "
                          f"{len(r.duplicadas)} duplicadas · {len(r.rejeitadas)} rejeitadas")
                with st.expander(titulo, expanded=bool(r.rejeitadas) or t == "prospect"):
                    t1, t2, t3, t4 = st.tabs(["Dados prontos", "Correções feitas", "Duplicadas", "Rejeitadas"])
                    with t1:
                        st.dataframe(r.df(), hide_index=True)
                    with t2:
                        d = oc[oc["tabela"] == t] if len(oc) else oc
                        if d.empty:
                            st.success("Nenhuma correção necessária: os dados já estavam no padrão.")
                        else:
                            f1, f2 = st.columns(2)
                            nivel = f1.radio("Tipo", ["todos", "corrigido", "aviso", "erro"], horizontal=True,
                                             key=f"nivel_{t}")
                            campos = ["(todos)"] + sorted(d["campo"].unique())
                            campo = f2.selectbox("Campo", campos, key=f"campo_{t}",
                                                 help="Escolha 'endereco' para conferir só as correções de endereço.")
                            if nivel != "todos":
                                d = d[d["nivel"] == nivel]
                            if campo != "(todos)":
                                d = d[d["campo"] == campo]
                            d = d.rename(columns={"linha": "Linha no CSV", "campo": "Campo", "nivel": "Tipo",
                                                  "antes": "Antes", "depois": "Depois", "mensagem": "O que foi feito"})
                            st.dataframe(d.drop(columns=["tabela"]), hide_index=True)
                    with t3:
                        if r.duplicadas:
                            st.dataframe(pd.DataFrame(r.duplicadas).rename(columns={
                                "linha": "Linha no CSV", "motivo": "Motivo", "id_existente": "ID já existente"}),
                                hide_index=True)
                        else:
                            st.caption("Nenhuma duplicada.")
                    with t4:
                        if r.rejeitadas:
                            st.dataframe(pd.DataFrame(r.rejeitadas), hide_index=True)
                        else:
                            st.caption("Nenhuma linha rejeitada.")
            b1, b2, b3 = st.columns(3)
            todas = [pd.DataFrame(r.rejeitadas).assign(tabela=t) for t, r in plano.resultados.items() if r.rejeitadas]
            b1.download_button("⬇️ Relatório de correções", csv_bytes(oc), "relatorio_correcoes.csv", "text/csv",
                               key="dl_oc", disabled=oc.empty)
            b2.download_button("⬇️ Linhas rejeitadas", csv_bytes(pd.concat(todas)) if todas else b"",
                               "linhas_rejeitadas.csv", "text/csv", key="dl_rej", disabled=not todas)
            pront = [r.df().assign(tabela=t) for t, r in plano.resultados.items() if r.prontas]
            b3.download_button("⬇️ Dados tratados", csv_bytes(pd.concat(pront)) if pront else b"",
                               "dados_tratados.csv", "text/csv", key="dl_ok", disabled=not pront)

        # -------------------------------------------------------------- inserção
        with card("insercao", "3", "Inserir no banco",
                  "A gravação é uma única transação: se algo falhar, nada é inserido. Depois você pode reverter."):
            bloquear = st.checkbox("Bloquear a inserção se houver linhas rejeitadas", value=False, key="bloquear")
            confirma = st.checkbox("Revisei o relatório e quero inserir estes dados", key="confirma")
            motivo_off = None
            if banco is None:
                motivo_off = "Sem conexão com o banco."
            elif plano.total_prontas == 0:
                motivo_off = "Não há linhas novas para inserir."
            elif bloquear and plano.total_rejeitadas:
                motivo_off = "Há linhas rejeitadas e o bloqueio está ligado."
            if motivo_off:
                st.caption(f"⚠️ {motivo_off}")
            if st.button(f"✅ Inserir {fmt(plano.total_prontas)} linhas", type="primary",
                         disabled=bool(motivo_off) or not confirma, key="btn_inserir"):
                with st.spinner("Gravando no banco…"):
                    try:
                        lote = banco.inserir_lote(plano, st.session_state.get("plano_descricao", ""),
                                                  st.session_state.get("plano_arquivos", []))
                        st.session_state["inserido"] = (lote, banco.contagem_lote(lote))
                        st.session_state["plano"] = None
                        st.rerun()
                    except ErroIngestao as e:
                        st.error(str(e))

    if st.session_state.get("inserido"):
        lote, cont = st.session_state["inserido"]
        resumo = " · ".join(f"{ROTULOS[t]}: {n}" for t, n in cont.items())
        st.success(f"✅ Lote **{lote}** inserido com sucesso — {resumo}. "
                   "Para desfazer, abra a aba **Histórico e reversão**. O painel (dashboard) se atualiza sozinho em instantes.")

# ============================================================================
# ABA 2 — HISTÓRICO E REVERSÃO
# ============================================================================
with aba_hist:
    with card("hist", "", "Lotes inseridos", "Cada ingestão fica registrada. Reverter apaga exatamente o que aquele lote adicionou."):
        if banco is None:
            st.info("Conecte ao banco para ver o histórico.")
        else:
            lotes = banco.listar_lotes()
            if lotes.empty:
                st.info("Nenhuma ingestão registrada ainda.")
            else:
                def linhas_do_resumo(s):
                    try:
                        d = json.loads(s or "{}")
                        return " · ".join(f"{ROTULOS.get(k, k)}: {v}" for k, v in d.items() if k in ROTULOS)
                    except ValueError:
                        return ""
                vis = lotes.assign(inseridas=lotes["resumo"].map(linhas_do_resumo))[
                    ["id_lote", "criado_em", "descricao", "status", "inseridas", "arquivos", "revertido_em"]]
                st.dataframe(vis.rename(columns={"id_lote": "Lote", "criado_em": "Criado em", "descricao": "Descrição",
                                                 "status": "Status", "inseridas": "Linhas inseridas",
                                                 "arquivos": "Arquivos", "revertido_em": "Revertido em"}),
                             hide_index=True)
                ids = list(lotes["id_lote"])
                rot = {r.id_lote: f"{r.id_lote} — {r.descricao or 'sem descrição'} ({r.status})" for r in lotes.itertuples()}
                sel = st.selectbox("Escolha um lote", ids, format_func=lambda i: rot[i], key="lote_sel")
                st_sel = lotes.loc[lotes["id_lote"] == sel, "status"].iloc[0]
                if st_sel != "ativo":
                    st.info("Este lote já foi revertido.")
                else:
                    imp = banco.impacto_reversao(sel)
                    total = sum(imp["apagar"].values())
                    st.markdown("**O que será apagado:** " + (" · ".join(f"{ROTULOS[t]}: {n}" for t, n in imp["apagar"].items()) or "nada"))
                    if imp["eventos_de_outros"]:
                        st.warning(f"⚠️ {imp['eventos_de_outros']} evento(s) de OUTRO lote (ou do banco original) estão ligados a "
                                   "prospects deste lote e serão apagados junto. Se possível, reverta primeiro os lotes mais recentes.")
                    if imp["eventos_perdem_vinculo"]:
                        st.warning(f"⚠️ {imp['eventos_perdem_vinculo']} evento(s) usam vendedor/cardápio/tema deste lote e ficarão "
                                   "sem esse vínculo.")
                    ok = st.checkbox(f"Entendi: vou apagar {fmt(total)} linhas permanentemente", key="confirma_rev")
                    if st.button("↩️ Reverter este lote", key="btn_reverter", disabled=not ok):
                        with st.spinner("Revertendo…"):
                            try:
                                apagadas = banco.reverter_lote(sel)
                                st.session_state["revertido"] = apagadas
                                st.session_state.pop("inserido", None)
                                st.rerun()
                            except ErroIngestao as e:
                                st.error(str(e))
    if st.session_state.get("revertido") is not None:
        ap = st.session_state.pop("revertido")
        st.success("↩️ Lote revertido. Apagado: " + " · ".join(f"{ROTULOS[t]}: {n}" for t, n in ap.items() if n))

# ============================================================================
# ABA 3 — COMO FUNCIONA
# ============================================================================
with aba_ajuda:
    with card("ajuda", "", "O que o ETL corrige", "Tudo é conferido ANTES de gravar, e você vê cada correção no relatório."):
        st.markdown("""
**Endereço (prospects)** — o texto é decomposto e reescrito no padrão
`Rua, número - Bairro, Cidade - UF, CEP, Brasil`:
- remove a repetição de cidade/UF/CEP/país que vem duplicada nos arquivos;
- quando a cidade ou o CEP do texto contradizem as colunas `cidade`/`cep`, prevalecem as colunas;
- expande abreviações (`R.`, `Av.`, `Rod.`, `Jd.`, `Vl.`), ajusta maiúsculas/minúsculas e acentos quebrados (`SÃ£o` → `São`);
- CEP em `00000-000` (devolve o zero perdido: `9070529` → `09070-529`);
- estado vira sigla (`São Paulo` → `SP`); cidades abreviadas ou com erro de digitação viram o nome oficial;
- `codigo_ibge` e `regiao` são preenchidos/conferidos pela cidade;
- coordenadas: aceita vírgula decimal, corrige sinal e latitude/longitude invertidas e troca pontos a mais de 30 km
  da cidade pelo ponto médio do bairro/cidade.

**Outros campos** — nomes em Title Case; telefone só com dígitos e DDD (remove +55, completa o 9);
e-mail em minúsculas e sem erro de domínio; datas em `AAAA-MM-DD` (aceita `05/03/2026`, `5-3-26`);
horários em `HH:MM:SS`; valores como `R$ 5.800,00`; status, tipo de evento, pagamento e canal de marketing padronizados.

**Regras do negócio** — evento fechado precisa de valor; quantidades não podem ser negativas;
todo evento precisa de um prospect existente; `qtd_ev` é mantido igual ao número de eventos.

**IDs** — se o ID do arquivo já existe no banco, a linha recebe um novo ID e as referências do mesmo lote são ajustadas.
Registros que já existem (ex.: mesmo nome + e-mail) são ignorados, e os eventos passam a apontar para o cadastro existente.

**Reversão** — cada lote guarda os IDs inseridos; reverter apaga exatamente esses registros.
        """)
        st.markdown("**Modelos de CSV (somente cabeçalho):**")
        cols = st.columns(len(TABELAS))
        for c, t in zip(cols, TABELAS):
            c.download_button(f"⬇️ {ROTULOS[t]}", (",".join(COLUNAS[t]) + "\n").encode("utf-8"),
                              f"modelo_{t}.csv", "text/csv", key=f"modelo_{t}")
