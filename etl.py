"""
ETL da Casa de Festas Ulabum
============================
Lê CSVs "sujos", descobre a qual tabela cada um pertence, limpa/valida cada campo
(com destaque para o ENDEREÇO dos prospects) e produz um PLANO de ingestão:
linhas prontas, correções feitas, duplicadas e rejeitadas.

Este módulo NÃO acessa o banco: ele recebe uma `Referencia` (retrato do que já existe).
"""
from __future__ import annotations

import csv
import io
import math
import re
import unicodedata
from dataclasses import dataclass, field
from datetime import date
from difflib import get_close_matches

import pandas as pd

# ----------------------------------------------------------------------------
# Estrutura das tabelas
# ----------------------------------------------------------------------------
TABELAS = ["cardapio", "tema", "vendedor", "prospect", "evento"]   # ordem de dependência
ROTULOS = {"cardapio": "Cardápios", "tema": "Temas", "vendedor": "Vendedores",
           "prospect": "Prospects", "evento": "Eventos"}
PK = {"cardapio": "id_cardapio", "tema": "id_tema", "vendedor": "id_vendedor",
      "prospect": "id_prospect", "evento": "id_evento"}
COLUNAS = {
    "cardapio": ["id_cardapio", "tipo"],
    "tema": ["id_tema", "nome_tema"],
    "vendedor": ["id_vendedor", "nome", "email", "telefone"],
    "prospect": ["id_prospect", "nome", "data_nasc", "sexo", "telefone", "email", "profissao", "endereco",
                 "marketing", "bairro", "cidade", "estado", "pais", "cep", "latitude", "longitude",
                 "qtd_ev", "codigo_ibge", "regiao"],
    "evento": ["id_evento", "tipo", "primeiro_contato", "data_interesse", "horario_interesse", "qtd_adultos",
               "qtd_criancas", "duracao", "status", "valor", "pagamento", "custo_evento",
               "fk_prospect", "fk_vendedor", "fk_cardapio", "fk_tema"],
}
INTEIROS = {"id_cardapio", "id_tema", "id_vendedor", "id_prospect", "id_evento", "telefone", "qtd_ev",
            "codigo_ibge", "qtd_adultos", "qtd_criancas", "fk_prospect", "fk_vendedor", "fk_cardapio", "fk_tema"}
DECIMAIS = {"latitude", "longitude", "valor", "custo_evento"}

ALIAS = {
    "cardapio": {"id_cardapio": ["id", "id_cardapio", "codigo"], "tipo": ["tipo", "cardapio", "nome", "nome_cardapio"]},
    "tema": {"id_tema": ["id", "id_tema", "codigo"], "nome_tema": ["nome_tema", "tema", "nome"]},
    "vendedor": {"id_vendedor": ["id", "id_vendedor", "codigo"], "nome": ["nome", "vendedor", "nome_vendedor"],
                 "email": ["email", "e_mail"], "telefone": ["telefone", "fone", "celular", "tel", "whatsapp"]},
    "prospect": {"id_prospect": ["id", "id_prospect", "codigo"], "nome": ["nome", "cliente", "nome_completo"],
                 "data_nasc": ["data_nasc", "data_nascimento", "nascimento", "dt_nasc", "data_de_nascimento"],
                 "sexo": ["sexo", "genero"], "telefone": ["telefone", "fone", "celular", "tel", "whatsapp"],
                 "email": ["email", "e_mail"], "profissao": ["profissao", "ocupacao"],
                 "endereco": ["endereco", "end", "address", "endereco_completo"],
                 "marketing": ["marketing", "canal", "origem", "canal_marketing"],
                 "bairro": ["bairro"], "cidade": ["cidade", "municipio"], "estado": ["estado", "uf"],
                 "pais": ["pais"], "cep": ["cep", "codigo_postal"], "latitude": ["latitude", "lat"],
                 "longitude": ["longitude", "lon", "lng", "long"], "qtd_ev": ["qtd_ev", "qtd_eventos"],
                 "codigo_ibge": ["codigo_ibge", "ibge", "cod_ibge"], "regiao": ["regiao"]},
    "evento": {"id_evento": ["id", "id_evento", "codigo"], "tipo": ["tipo", "tipo_evento"],
               "primeiro_contato": ["primeiro_contato", "data_contato", "contato"],
               "data_interesse": ["data_interesse", "data_evento", "data"],
               "horario_interesse": ["horario_interesse", "horario", "hora"],
               "qtd_adultos": ["qtd_adultos", "adultos"], "qtd_criancas": ["qtd_criancas", "criancas"],
               "duracao": ["duracao"], "status": ["status", "situacao"], "valor": ["valor", "receita"],
               "pagamento": ["pagamento", "forma_pagamento"], "custo_evento": ["custo_evento", "custo"],
               "fk_prospect": ["fk_prospect", "id_prospect", "prospect"],
               "fk_vendedor": ["fk_vendedor", "id_vendedor", "vendedor"],
               "fk_cardapio": ["fk_cardapio", "id_cardapio", "cardapio"], "fk_tema": ["fk_tema", "id_tema", "tema"]},
}

# ----------------------------------------------------------------------------
# Referências embutidas (conferidas com os dados já existentes no banco)
# ----------------------------------------------------------------------------
CIDADES_BASE = {   # cidade: (codigo_ibge, regiao, lat_centro, lon_centro)
    "Santo André": (3547809, "ABC Paulista", -23.663786, -46.538433),
    "São Paulo": (3550308, "Capital", -23.550574, -46.634501),
    "São Caetano do Sul": (3548807, "ABC Paulista", -23.622788, -46.548774),
    "São Bernardo do Campo": (3548708, "ABC Paulista", -23.709210, -46.550587),
    "Diadema": (3513801, "ABC Paulista", -23.686768, -46.612731),
    "Mauá": (3529401, "ABC Paulista", -23.670541, -46.461156),
    "Santos": (3548500, "Baixada Santista", -23.959593, -46.335125),
    "Campinas": (3509502, "Interior", -22.908332, -47.059986),
    "Guarulhos": (3518800, "Grande SP", -23.455014, -46.534245),
    "Sorocaba": (3552205, "Interior", -23.503347, -47.451092),
    "São José dos Campos": (3549904, "Vale do Paraíba", -23.180255, -45.887003),
    "Osasco": (3534401, "Grande SP", -23.527138, -46.790442),
    "Ribeirão Pires": (3543303, "ABC Paulista", -23.712944, -46.412823),
    "Jundiaí": (3525904, "Interior", -23.182809, -46.897353),
    "Mogi das Cruzes": (3530607, "Grande SP", -23.523958, -46.189447),
    "Ribeirão Preto": (3543402, "Interior", -21.176445, -47.808890),
    "Piracicaba": (3538709, "Interior", -22.724575, -47.657950),
    "Bauru": (3506003, "Interior", -22.309674, -49.068209),
    "São José do Rio Preto": (3549805, "Interior", -20.818250, -49.381842),
}
CIDADE_ALIAS = {   # apelidos/abreviações -> nome oficial
    "sbc": "São Bernardo do Campo", "s bernardo": "São Bernardo do Campo", "sao bernardo": "São Bernardo do Campo",
    "s bernardo do campo": "São Bernardo do Campo", "sao bernardo campo": "São Bernardo do Campo",
    "scs": "São Caetano do Sul", "s caetano": "São Caetano do Sul", "sao caetano": "São Caetano do Sul",
    "s caetano do sul": "São Caetano do Sul", "sto andre": "Santo André", "santo andre": "Santo André",
    "sa": "Santo André", "sp": "São Paulo", "sampa": "São Paulo", "s paulo": "São Paulo", "sjc": "São José dos Campos",
    "s jose dos campos": "São José dos Campos", "sao jose campos": "São José dos Campos",
    "rib preto": "Ribeirão Preto", "ribeirao preto": "Ribeirão Preto", "rib pires": "Ribeirão Pires",
    "mogi": "Mogi das Cruzes", "sjrp": "São José do Rio Preto", "rio preto": "São José do Rio Preto",
    "s jose do rio preto": "São José do Rio Preto", "mau": "Mauá",
}
TIPOS_EVENTO = ["Aniversário infantil", "Aniversário de 15 anos", "Aniversário de adulto", "Casamento",
                "Chá revelação", "Formatura"]
TIPO_ALIAS = {"aniversario adulto": "Aniversário de adulto", "aniversario de adulto": "Aniversário de adulto",
              "festa infantil": "Aniversário infantil", "aniversario crianca": "Aniversário infantil",
              "15 anos": "Aniversário de 15 anos", "debutante": "Aniversário de 15 anos",
              "aniversario 15 anos": "Aniversário de 15 anos", "cha de revelacao": "Chá revelação",
              "cha revelacao": "Chá revelação", "colacao de grau": "Formatura"}
MARKETING = {"instagram": "Instagram", "insta": "Instagram", "facebook": "Facebook", "face": "Facebook",
             "site": "Site", "google": "Google", "google ads": "Google", "indicacao": "Indicação",
             "faixada": "Faixada", "fachada": "Faixada", "abc das maes": "ABC das Mães", "convidado": "Convidado",
             "linkedin": "LinkedIn", "tv": "TV"}
CARDAPIOS = ["Ouro", "Prata", "Bronze", "Escolar"]
STATUS = {"Tornou-se cliente": ["tornou se cliente", "cliente", "fechado", "fechou", "ganho", "vendido", "convertido",
                                "contratado"],
          "Em negociação": ["em negociacao", "negociacao", "negociando", "em andamento", "aberto", "em aberto",
                            "proposta", "orcamento"],
          "Desistência": ["desistencia", "desistiu", "desistente", "perdido", "cancelado", "cancelou", "nao fechou",
                          "recusado"]}
PAGAMENTOS = {"Pix": ["pix"],
              "Cartão de crédito": ["cartao de credito", "credito", "cartao credito", "cc", "cartao"],
              "Cartão de débito": ["cartao de debito", "debito", "cartao debito"]}
UFS = {"acre": "AC", "alagoas": "AL", "amapa": "AP", "amazonas": "AM", "bahia": "BA", "ceara": "CE",
       "distrito federal": "DF", "espirito santo": "ES", "goias": "GO", "maranhao": "MA", "mato grosso": "MT",
       "mato grosso do sul": "MS", "minas gerais": "MG", "para": "PA", "paraiba": "PB", "parana": "PR",
       "pernambuco": "PE", "piaui": "PI", "rio de janeiro": "RJ", "rio grande do norte": "RN",
       "rio grande do sul": "RS", "rondonia": "RO", "roraima": "RR", "santa catarina": "SC", "sao paulo": "SP",
       "sergipe": "SE", "tocantins": "TO"}
SIGLAS = set(UFS.values())
ABREV_LOGRADOURO = {"r": "Rua", "rua": "Rua", "av": "Avenida", "avda": "Avenida", "avenida": "Avenida",
                    "al": "Alameda", "alameda": "Alameda", "tv": "Travessa", "trav": "Travessa",
                    "travessa": "Travessa", "rod": "Rodovia", "rodovia": "Rodovia", "est": "Estrada",
                    "estr": "Estrada", "estrada": "Estrada", "pc": "Praça", "pca": "Praça", "praca": "Praça",
                    "lgo": "Largo", "largo": "Largo"}
ABREV_BAIRRO = {"jd": "Jardim", "vl": "Vila", "pq": "Parque", "res": "Residencial", "cj": "Conjunto",
                "sta": "Santa", "sto": "Santo", "pte": "Ponte", "ctr": "Centro"}
PARTICULAS = {"da", "de", "do", "das", "dos", "e", "di", "du", "del", "la"}
LIMITE_DISTANCIA_KM = 30
TYPOS_EMAIL = {"gmial.com": "gmail.com", "gamil.com": "gmail.com", "gmail.con": "gmail.com", "gmail.co": "gmail.com",
               "hotmial.com": "hotmail.com", "hotmail.con": "hotmail.com", "outlok.com": "outlook.com",
               "yaho.com": "yahoo.com", "yahoo.con": "yahoo.com"}


# ----------------------------------------------------------------------------
# Utilidades de texto
# ----------------------------------------------------------------------------
def chave(s) -> str:
    """minúsculas, sem acento, sem pontuação: 'São  Paulo.' -> 'sao paulo'"""
    s = unicodedata.normalize("NFD", str(s or "").lower())
    s = "".join(c for c in s if unicodedata.category(c) != "Mn")
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", s)).strip()


def consertar_texto(s) -> str:
    """Tira lixo invisível, quebras de linha, espaços duplicados e conserta acentos quebrados (SÃ£o -> São)."""
    if s is None or (isinstance(s, float) and math.isnan(s)):
        return ""
    s = str(s)
    if re.search(r"[ÃÂ][\u0080-\u00bf\u00a1-\u00ff]", s):
        for enc in ("cp1252", "latin-1"):
            try:
                s = s.encode(enc).decode("utf-8")
                break
            except (UnicodeEncodeError, UnicodeDecodeError):
                continue
    s = unicodedata.normalize("NFC", s).replace("\u00a0", " ").replace("\ufeff", "")
    s = re.sub(r"[\r\n\t]+", " ", s)
    s = re.sub(r"[\x00-\x1f\x7f]", "", s)
    s = re.sub(r"\s{2,}", " ", s).strip()
    if s.lower() in {"nan", "none", "null", "n/a", "na", "-", "--", "nd", "#n/d", "#n/a", "nulo"}:
        return ""
    return s


def titulo_pt(s, forcar: bool = False) -> str:
    """Title Case em português ('maria DA silva' -> 'Maria da Silva').
    Só mexe se o texto estiver TODO em maiúsculas ou TODO em minúsculas (ou se forcar=True)."""
    s = consertar_texto(s)
    if s and not forcar and not (s.isupper() or s.islower()):
        # texto já em caixa mista: só ajusta "Dos/Da/De..." no meio da frase ("Rua Dos Pinheiros" -> "Rua dos Pinheiros")
        return re.sub(r"(?<=\s)(Da|De|Do|Das|Dos)(?=\s)", lambda m: m.group(1).lower(), s)
    if not s:
        return s
    n = [0]

    def f(m):
        w = m.group(0).lower()
        n[0] += 1
        return w if (w in PARTICULAS and n[0] > 1) else w[:1].upper() + w[1:]

    return re.sub(r"[^\W\d_]+", f, s)


def melhor_candidato(txt, candidatos: dict, cutoff=0.84):
    """candidatos: chave -> valor. Procura igual; senão, parecido (erro de digitação)."""
    k = chave(txt)
    if not k:
        return None
    if k in candidatos:
        return candidatos[k]
    achou = get_close_matches(k, list(candidatos), n=1, cutoff=cutoff)
    return candidatos[achou[0]] if achou else None


# ----------------------------------------------------------------------------
# Conversores de campos
# ----------------------------------------------------------------------------
def parse_data(s):
    """-> (iso 'AAAA-MM-DD' | None, nota | None). Aceita 2024-03-05, 05/03/2024, 5-3-24, com hora, etc."""
    s = consertar_texto(s)
    if not s:
        return None, None
    s = re.sub(r"[T ]\d{1,2}:\d{2}(:\d{2})?(\.\d+)?Z?$", "", s)
    nota = None
    m = re.fullmatch(r"(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})", s)
    if m:
        y, mo, d = int(m[1]), int(m[2]), int(m[3])
    else:
        m = re.fullmatch(r"(\d{1,2})[-/.](\d{1,2})[-/.](\d{2}|\d{4})", s)
        if not m:
            return None, None
        a, b, y = int(m[1]), int(m[2]), m[3]
        y = int(y) if len(y) == 4 else (2000 + int(y) if int(y) <= 30 else 1900 + int(y))
        if b > 12 and a <= 12:
            mo, d, nota = a, b, "lida como mês/dia (formato americano)"
        else:
            d, mo = a, b
    try:
        return date(y, mo, d).isoformat(), nota
    except ValueError:
        return None, None


def parse_hora(s):
    """'18h', '18:30', '1800', '18h30min' -> '18:30:00'"""
    s = consertar_texto(s).lower()
    if not s:
        return None
    h = mi = sec = None
    m = re.fullmatch(r"(\d{1,2}):(\d{2})(?::(\d{2}))?(?:\.\d+)?", s)
    if m:
        h, mi, sec = int(m[1]), int(m[2]), int(m[3] or 0)
    else:
        m = re.fullmatch(r"(\d{1,2})\s*(?:h|hs|hr|hrs|horas?)\s*(?:e\s*)?(\d{1,2})?\s*(?:min\w*)?", s)
        if m:
            h, mi, sec = int(m[1]), int(m[2] or 0), 0
        else:
            m = re.fullmatch(r"(\d{2})(\d{2})", s)
            if m:
                h, mi, sec = int(m[1]), int(m[2]), 0
            elif re.fullmatch(r"\d{1,2}", s):
                h, mi, sec = int(s), 0, 0
    if h is None or h > 23 or mi > 59 or sec > 59:
        return None
    return f"{h:02d}:{mi:02d}:{sec:02d}"


def parse_num(s):
    """Dinheiro/decimal brasileiro ou americano: 'R$ 5.800,00' -> 5800.0 ; '5800.5' -> 5800.5"""
    s = consertar_texto(s)
    if not s:
        return None
    s = re.sub(r"(?i)r\$|reais|\s", "", s).replace("−", "-")
    neg = s.startswith("-") or (s.startswith("(") and s.endswith(")"))
    s = s.strip("()-")
    if not re.fullmatch(r"[\d.,]+", s or "x"):
        return None
    if "," in s and "." in s:
        dec = "," if s.rfind(",") > s.rfind(".") else "."
        s = s.replace("." if dec == "," else ",", "").replace(dec, ".")
    elif "," in s:
        partes = s.split(",")
        s = s.replace(",", "") if (len(partes) > 2 or (len(partes) == 2 and len(partes[1]) == 3)) else s.replace(",", ".")
    elif "." in s and re.fullmatch(r"[1-9]\d{0,2}(\.\d{3})+", s):
        s = s.replace(".", "")
    try:
        v = float(s)
    except ValueError:
        return None
    return -v if neg else v


def parse_int(s):
    s = consertar_texto(s)
    if not s:
        return None
    v = parse_num(re.sub(r"[^\d.,\-]", "", s))
    if v is None or abs(v - round(v)) > 1e-9:
        return None
    return int(round(v))


def parse_coord(s):
    s = consertar_texto(s).replace("−", "-").replace(",", ".")
    s = re.sub(r"[^\d.\-]", "", s)
    try:
        return float(s)
    except ValueError:
        return None


def parse_tel(s):
    """-> (int|None, nota). Remove +55, 0, máscara; completa o 9 de celulares antigos."""
    d = re.sub(r"\D", "", consertar_texto(s))
    if not d:
        return None, None
    nota = None
    if d.startswith("00"):
        d = d[2:]
    if d.startswith("55") and len(d) in (12, 13):
        d = d[2:]
    if d.startswith("0") and len(d) in (11, 12):
        d = d[1:]
    if len(d) == 10 and d[2] in "6789":
        d, nota = d[:2] + "9" + d[2:], "celular de 8 dígitos: incluído o dígito 9"
    if len(d) in (10, 11) and 11 <= int(d[:2]) <= 99 and (len(d) == 10 or d[2] == "9"):
        return int(d), nota
    return None, None


def parse_email(s):
    """-> (email|None, nota)"""
    e = consertar_texto(s).lower().replace(" ", "")
    if not e:
        return None, None
    nota = None
    if "@" in e:
        usuario, _, dominio = e.rpartition("@")
        if dominio in TYPOS_EMAIL:
            e, nota = f"{usuario}@{TYPOS_EMAIL[dominio]}", "domínio com erro de digitação corrigido"
    return (e, nota) if re.fullmatch(r"[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}", e) else (None, None)


def parse_cep(s):
    d = re.sub(r"\D", "", consertar_texto(s))
    if len(d) == 7:
        d = "0" + d     # CEPs de SP começam com 0 e perdem o zero quando viram número
    return f"{d[:5]}-{d[5:]}" if len(d) == 8 else None


def parse_uf(s):
    t = consertar_texto(s)
    if t.upper() in SIGLAS:
        return t.upper()
    return UFS.get(chave(t))


def parse_sexo(s):
    k = chave(s)
    if k in {"m", "masculino", "masc", "homem", "h"}:
        return "M"
    if k in {"f", "feminino", "fem", "mulher"}:
        return "F"
    return None


def distancia_km(lat1, lon1, lat2, lon2):
    r, a = 6371.0, math.radians
    d = math.sin((a(lat2) - a(lat1)) / 2) ** 2 + math.cos(a(lat1)) * math.cos(a(lat2)) * math.sin((a(lon2) - a(lon1)) / 2) ** 2
    return 2 * r * math.asin(math.sqrt(d))


# ----------------------------------------------------------------------------
# ENDEREÇO
# ----------------------------------------------------------------------------
def limpar_logradouro(s) -> str:
    s = titulo_pt(s)
    if not s:
        return ""
    t = s.split(" ")
    k = t[0].lower().rstrip(".")
    if k in ABREV_LOGRADOURO:
        t[0] = ABREV_LOGRADOURO[k]
    return " ".join(t)


def limpar_bairro(s) -> str:
    s = titulo_pt(s)
    if not s:
        return ""
    t = s.split(" ")
    k = t[0].lower().rstrip(".")
    if k in ABREV_BAIRRO:
        t[0] = ABREV_BAIRRO[k]
    return " ".join(t)


def limpar_numero(s) -> str:
    s = consertar_texto(s)
    if not s:
        return ""
    if re.fullmatch(r"(?i)s\s*/?\s*n|sem\s*n[uú]mero|sn", s):
        return "s/n"
    s = re.sub(r"(?i)^(n[º°o.]*|num(ero)?|nº)\s*", "", s).strip()
    return s.upper() if re.match(r"(?i)km\b", s) else s


def decompor_endereco(texto: str) -> dict:
    """Quebra um endereço livre em partes. Entende o formato
    'Rua X, 12 - Bairro, Cidade - UF, 00000-000, Brasil[, Cidade - UF, 00000-000, Brasil]'
    e também formatos mais soltos."""
    t = consertar_texto(texto)
    r = dict(logradouro="", numero="", bairro="", cidades=[], ufs=[], ceps=[])
    segs = [x.strip() for x in t.split(",") if x.strip()]
    for i, sg in enumerate(segs):
        if i > 0 and re.fullmatch(r"\d{2}\.?\d{3}-?\d{3}|\d{7}", sg):   # CEP (também sem zero à esquerda ou com ponto)
            r["ceps"].append(sg)
            continue
        if chave(sg) in {"brasil", "brazil", "br"}:
            continue
        m = re.fullmatch(r"(.+?)\s+-\s+([A-Za-z]{2})", sg)
        if m and m[2].upper() in SIGLAS and i > 0:
            r["cidades"].append(m[1].strip())
            r["ufs"].append(m[2].upper())
            continue
        if i > 0 and len(sg) == 2 and sg.upper() in SIGLAS:     # sigla de UF solta ("..., São Paulo, SP")
            r["ufs"].append(sg.upper())
            continue
        if i == 0:
            rua, _, resto = sg.partition(" - ")                  # "Rua X - Centro" (sem vírgula)
            if resto and not r["bairro"]:
                r["bairro"] = resto.strip()
            m = re.fullmatch(r"(.*\D)\s+(\d+\w*(?:/\w+)?)", rua)
            if m and not r["numero"]:
                r["logradouro"], r["numero"] = m[1].strip(), m[2]
            else:
                r["logradouro"] = rua.strip()
            continue
        if " - " in sg and not (r["numero"] and r["bairro"]):
            num, _, bai = sg.partition(" - ")
            if not r["numero"]:
                r["numero"] = num.strip()
            if not r["bairro"]:
                r["bairro"] = bai.strip()
            continue
        if not r["numero"] and re.fullmatch(r"(?i)(n[º°o.]*\s*)?\d+\w*|s\s*/?\s*n", sg):
            r["numero"] = sg
        elif not r["bairro"]:
            r["bairro"] = sg
        else:
            r["cidades"].append(sg)
    if not r["ceps"]:
        r["ceps"] = re.findall(r"\b\d{5}-?\d{3}\b", t)
    return r


def montar_endereco(logradouro, numero, bairro, cidade, uf, cep, pais) -> str:
    p1 = logradouro
    if numero:
        p1 = f"{p1}, {numero}" if p1 else numero
    if bairro:
        p1 = f"{p1} - {bairro}" if p1 else bairro
    p2 = f"{cidade} - {uf}" if cidade and uf else (cidade or uf)
    return ", ".join(x for x in (p1, p2, cep, pais) if x)


# ----------------------------------------------------------------------------
# Ocorrências (log de tudo que o ETL fez)
# ----------------------------------------------------------------------------
class Ocorr:
    def __init__(self, tabela, linha):
        self.tabela, self.linha, self.itens = tabela, linha, []

    def _add(self, nivel, campo, antes, depois, msg):
        self.itens.append(dict(tabela=self.tabela, linha=self.linha, campo=campo, nivel=nivel,
                               antes="" if antes is None else str(antes),
                               depois="" if depois is None else str(depois), mensagem=msg))

    def corrigiu(self, campo, antes, depois, msg="padronizado"):
        a, d = ("" if antes is None else str(antes)).strip(), ("" if depois is None else str(depois)).strip()
        if a != d:
            self._add("corrigido", campo, a, d, msg)

    def aviso(self, campo, valor, msg):
        self._add("aviso", campo, valor, "", msg)

    def erro(self, campo, valor, msg):
        self._add("erro", campo, valor, "", msg)

    @property
    def tem_erro(self):
        return any(i["nivel"] == "erro" for i in self.itens)


# ----------------------------------------------------------------------------
# Referência (retrato do que já existe no banco)
# ----------------------------------------------------------------------------
@dataclass
class Referencia:
    ids: dict = field(default_factory=lambda: {t: set() for t in TABELAS})
    cardapio: dict = field(default_factory=dict)     # chave(tipo) -> id
    tema: dict = field(default_factory=dict)         # chave(nome) -> id
    vend_email: dict = field(default_factory=dict)   # email -> id
    vend_nome: dict = field(default_factory=dict)    # chave(nome) -> id
    prospects: dict = field(default_factory=dict)    # chave(nome) -> [(id, email, telefone, data_nasc)]
    eventos: dict = field(default_factory=dict)      # (fk_prospect, data, hora, chave(tipo)) -> id
    cidades: dict = field(default_factory=lambda: dict(CIDADES_BASE))
    bairros: dict = field(default_factory=dict)      # (chave cidade, chave bairro) -> (lat, lon)
    online: bool = False

    def proximo_id(self, tabela, usados=()):
        return max(list(self.ids[tabela]) + list(usados) + [0]) + 1

    @classmethod
    def vazia(cls):
        return cls()

    @classmethod
    def de_tabelas(cls, tb: dict):
        """tb: {'cardapio': DataFrame, ...} lidos do banco."""
        ref = cls(online=True)

        def linhas(t):
            df = tb.get(t)
            return [] if df is None else df.astype(object).where(df.notna(), None).to_dict("records")

        for t in TABELAS:
            for r in linhas(t):
                v = parse_int(r.get(PK[t]))
                if v is not None:
                    ref.ids[t].add(v)
        for r in sorted(linhas("cardapio"), key=lambda x: parse_int(x["id_cardapio"]) or 0):
            ref.cardapio.setdefault(chave(r["tipo"]), parse_int(r["id_cardapio"]))
        for r in sorted(linhas("tema"), key=lambda x: parse_int(x["id_tema"]) or 0):
            ref.tema.setdefault(chave(r["nome_tema"]), parse_int(r["id_tema"]))
        for r in sorted(linhas("vendedor"), key=lambda x: parse_int(x["id_vendedor"]) or 0):
            i = parse_int(r["id_vendedor"])
            if r.get("email"):
                ref.vend_email.setdefault(str(r["email"]).lower().strip(), i)
            ref.vend_nome.setdefault(chave(r["nome"]), i)
        acum = {}
        for r in sorted(linhas("prospect"), key=lambda x: parse_int(x["id_prospect"]) or 0):
            i = parse_int(r["id_prospect"])
            ref.prospects.setdefault(chave(r["nome"]), []).append(
                (i, str(r.get("email") or "").lower().strip(), parse_int(r.get("telefone")),
                 str(r.get("data_nasc") or "")[:10]))
            cid, bai = consertar_texto(r.get("cidade")), consertar_texto(r.get("bairro"))
            if cid:
                ibge, reg = parse_int(r.get("codigo_ibge")), consertar_texto(r.get("regiao"))
                lat, lon = parse_coord(r.get("latitude")), parse_coord(r.get("longitude"))
                if cid not in ref.cidades and ibge and reg:
                    ref.cidades[cid] = (ibge, reg, None, None)
                if lat is not None and lon is not None:
                    acum.setdefault((chave(cid), chave(bai)), []).append((lat, lon))
        for k, pts in acum.items():
            la, lo = sorted(p[0] for p in pts), sorted(p[1] for p in pts)
            ref.bairros[k] = (la[len(la) // 2], lo[len(lo) // 2])
        for r in sorted(linhas("evento"), key=lambda x: parse_int(x["id_evento"]) or 0):
            k = (parse_int(r.get("fk_prospect")), str(r.get("data_interesse") or "")[:10],
                 str(r.get("horario_interesse") or ""), chave(r.get("tipo")))
            ref.eventos.setdefault(k, parse_int(r["id_evento"]))
        return ref


# ----------------------------------------------------------------------------
# Leitura tolerante de CSV
# ----------------------------------------------------------------------------
def ler_csv(conteudo: bytes) -> tuple[pd.DataFrame, dict]:
    """Descobre codificação (UTF-8/Excel) e separador (, ; tab |), repara endereços com vírgula sem aspas."""
    info = {"encoding": "utf-8", "delimitador": ",", "reparadas": 0}
    texto = None
    for enc in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            texto, info["encoding"] = conteudo.decode(enc), enc
            break
        except UnicodeDecodeError:
            continue
    primeira = next((l for l in texto.splitlines() if l.strip()), "")
    cont = {d: primeira.count(d) for d in (",", ";", "\t", "|")}
    delim = max(cont, key=cont.get) if max(cont.values()) > 0 else ","
    info["delimitador"] = delim
    linhas = [r for r in csv.reader(io.StringIO(texto), delimiter=delim) if any(c.strip() for c in r)]
    if not linhas:
        return pd.DataFrame(), info
    cab = [c.strip().lstrip("\ufeff") for c in linhas[0]]
    i_end = next((i for i, c in enumerate(cab) if chave(c) in ("endereco", "address", "end")), None)
    dados = []
    for r in linhas[1:]:
        if len(r) > len(cab):
            extra = len(r) - len(cab)
            if i_end is not None:
                r = r[:i_end] + [", ".join(r[i_end:i_end + extra + 1])] + r[i_end + extra + 1:]
                info["reparadas"] += 1
            else:
                r = r[:len(cab)]
        r = r + [""] * (len(cab) - len(r))
        dados.append(r)
    return pd.DataFrame(dados, columns=cab), info


def renomear_colunas(df: pd.DataFrame, tabela: str):
    """-> (df com colunas padronizadas, ignoradas, ausentes)"""
    rev = {}
    for canon, apelidos in ALIAS[tabela].items():
        for a in apelidos:
            rev.setdefault(a, canon)
    novo, ignoradas = {}, []
    for c in df.columns:
        k = chave(c).replace(" ", "_")
        if k in rev and rev[k] not in novo:
            novo[rev[k]] = df[c]
        else:
            ignoradas.append(c)
    out = pd.DataFrame(novo)
    ausentes = [c for c in COLUNAS[tabela] if c not in out.columns]
    for c in ausentes:
        out[c] = ""
    return out[COLUNAS[tabela]], ignoradas, ausentes


def detectar_tabela(colunas, nome_arquivo="") -> str | None:
    cols = {chave(c).replace(" ", "_") for c in colunas}
    exclusivas = {}
    for t, d in ALIAS.items():
        for canon, aps in d.items():
            for a in aps:
                exclusivas.setdefault(a, set()).add(t)
    melhor, melhor_pts = None, 0.0
    for t in TABELAS:
        pts = 0.0
        for canon, aps in ALIAS[t].items():
            if any(a in cols for a in aps):
                alvo = [a for a in aps if a in cols]
                pts += 2.0 if all(len(exclusivas[a]) == 1 for a in alvo) else 0.5
        nome = chave(nome_arquivo)
        if t in nome or (t == "cardapio" and "cardapio" in nome) or (t == "evento" and "evento" in nome):
            pts += 1.5
        if pts > melhor_pts + 1e-9:
            melhor, melhor_pts = t, pts
    return melhor if melhor_pts >= 1.0 else None


# ----------------------------------------------------------------------------
# Resultado / plano
# ----------------------------------------------------------------------------
@dataclass
class ResultadoTabela:
    tabela: str
    arquivo: str = ""
    lidas: int = 0
    linhas: list = field(default_factory=list)        # prontas p/ inserir (dicts com id final)
    linhas_corrigidas: int = 0
    ocorrencias: list = field(default_factory=list)
    rejeitadas: list = field(default_factory=list)    # {linha, motivo, + dados originais}
    duplicadas: list = field(default_factory=list)    # {linha, motivo, id_existente}
    info: dict = field(default_factory=dict)

    @property
    def prontas(self):
        return len(self.linhas)

    def df(self) -> pd.DataFrame:
        if not self.linhas:
            return pd.DataFrame(columns=COLUNAS[self.tabela])
        d = pd.DataFrame(self.linhas)[COLUNAS[self.tabela]]
        for c in d.columns:
            if c in INTEIROS:
                d[c] = d[c].astype("Int64")
        return d


@dataclass
class Plano:
    resultados: dict = field(default_factory=dict)
    ajustes_qtd_ev: dict = field(default_factory=dict)    # id_prospect existente -> nº de eventos novos
    avisos_gerais: list = field(default_factory=list)

    @property
    def total_prontas(self):
        return sum(r.prontas for r in self.resultados.values())

    @property
    def total_rejeitadas(self):
        return sum(len(r.rejeitadas) for r in self.resultados.values())

    def ocorrencias_df(self) -> pd.DataFrame:
        todas = [o for r in self.resultados.values() for o in r.ocorrencias]
        cols = ["tabela", "linha", "campo", "nivel", "antes", "depois", "mensagem"]
        return pd.DataFrame(todas, columns=cols) if todas else pd.DataFrame(columns=cols)


# ----------------------------------------------------------------------------
# Limpeza por tabela
# ----------------------------------------------------------------------------
def _canon_cidade(txt, ref: Referencia):
    """-> (nome_oficial, conhecida). Resolve abreviações e erros de digitação."""
    t = consertar_texto(txt)
    if not t:
        return "", False
    k = chave(t)
    base = {chave(c): c for c in ref.cidades}
    if k in base:
        return base[k], True
    if k in CIDADE_ALIAS:
        return CIDADE_ALIAS[k], True
    k2 = re.sub(r"\b(sto)\b", "santo", re.sub(r"\b(sta)\b", "santa", re.sub(r"\bs\b", "sao", k)))
    if k2 in base:
        return base[k2], True
    achou = get_close_matches(k2, list(base), n=1, cutoff=0.84)
    if achou:
        return base[achou[0]], True
    return titulo_pt(t, forcar=True), False


def limpar_cardapio(r, ref, O):
    tipo = titulo_pt(r["tipo"], forcar=True)
    if not tipo:
        O.erro("tipo", r["tipo"], "tipo do cardápio vazio")
        return None
    canon = melhor_candidato(tipo, {chave(c): c for c in CARDAPIOS}, 0.8)
    if canon:
        O.corrigiu("tipo", r["tipo"], canon)
        tipo = canon
    else:
        O.aviso("tipo", tipo, "cardápio novo: o painel só exibe Ouro, Prata, Bronze e Escolar")
    return {"tipo": tipo}


def limpar_tema(r, ref, O):
    nome = titulo_pt(r["nome_tema"])
    if not nome:
        O.erro("nome_tema", r["nome_tema"], "nome do tema vazio")
        return None
    canon = melhor_candidato(nome, {k: v for k, v in _nomes_temas(ref).items()}, 0.9)
    if canon and canon != nome:
        nome = canon
    O.corrigiu("nome_tema", r["nome_tema"], nome)
    return {"nome_tema": nome}


def _nomes_temas(ref):
    return {k: k.title() for k in ref.tema}   # só usado para aproximar grafias; o nome final vem do arquivo


def limpar_vendedor(r, ref, O):
    nome = titulo_pt(r["nome"])
    if not nome:
        O.erro("nome", r["nome"], "nome do vendedor vazio")
        return None
    O.corrigiu("nome", r["nome"], nome)
    email, nota = parse_email(r["email"])
    if consertar_texto(r["email"]) and not email:
        O.aviso("email", r["email"], "e-mail inválido: gravado vazio")
    elif consertar_texto(r["email"]):
        O.corrigiu("email", r["email"], email, nota or "e-mail padronizado (minúsculas)")
    tel, nota = parse_tel(r["telefone"])
    if consertar_texto(r["telefone"]) and tel is None:
        O.aviso("telefone", r["telefone"], "telefone inválido: gravado vazio")
    elif consertar_texto(r["telefone"]):
        O.corrigiu("telefone", r["telefone"], tel, nota or "telefone padronizado (só dígitos, com DDD)")
    return {"nome": nome, "email": email, "telefone": tel}


def limpar_prospect(r, ref, O):
    nome = titulo_pt(r["nome"])
    if not nome:
        O.erro("nome", r["nome"], "nome vazio")
        return None
    O.corrigiu("nome", r["nome"], nome, "nome padronizado")
    out = {"nome": nome}

    # --- datas, contato ---
    iso, nota = parse_data(r["data_nasc"])
    if consertar_texto(r["data_nasc"]):
        hoje = date.today().year
        if iso is None:
            O.aviso("data_nasc", r["data_nasc"], "data de nascimento inválida: gravada vazia")
        elif not (1900 <= int(iso[:4]) <= hoje):
            O.aviso("data_nasc", r["data_nasc"], "ano de nascimento implausível: gravada vazia")
            iso = None
        else:
            O.corrigiu("data_nasc", r["data_nasc"], iso, nota or "data convertida para AAAA-MM-DD")
    out["data_nasc"] = iso
    s = parse_sexo(r["sexo"])
    if consertar_texto(r["sexo"]) and s is None:
        O.aviso("sexo", r["sexo"], "valor de sexo não reconhecido: gravado vazio")
    elif s:
        O.corrigiu("sexo", r["sexo"], s)
    out["sexo"] = s
    tel, nota = parse_tel(r["telefone"])
    if consertar_texto(r["telefone"]) and tel is None:
        O.aviso("telefone", r["telefone"], "telefone inválido: gravado vazio")
    elif consertar_texto(r["telefone"]):
        O.corrigiu("telefone", r["telefone"], tel, nota or "telefone padronizado (só dígitos, com DDD)")
    out["telefone"] = tel
    email, nota = parse_email(r["email"])
    if consertar_texto(r["email"]) and not email:
        O.aviso("email", r["email"], "e-mail inválido: gravado vazio")
    elif consertar_texto(r["email"]):
        O.corrigiu("email", r["email"], email, nota or "e-mail padronizado (minúsculas)")
    out["email"] = email
    prof = titulo_pt(r["profissao"])
    O.corrigiu("profissao", r["profissao"], prof)
    out["profissao"] = prof or None

    # --- canal de marketing ---
    mk_raw = consertar_texto(r["marketing"])
    if mk_raw:
        mk = melhor_candidato(mk_raw, MARKETING, 0.85)
        if mk is None:
            mk = titulo_pt(mk_raw)
            O.aviso("marketing", mk_raw, "canal novo: o painel o exibirá em 'Outros' até ser cadastrado")
        else:
            O.corrigiu("marketing", mk_raw, mk, "canal padronizado")
        out["marketing"] = mk
    else:
        out["marketing"] = None

    # --- localização (a parte crítica) ---
    dec = decompor_endereco(r["endereco"])
    cidade, conhecida = _canon_cidade(r["cidade"], ref)
    cid_raw = consertar_texto(r["cidade"])
    if cid_raw:
        O.corrigiu("cidade", cid_raw, cidade, "cidade padronizada (grafia oficial)")
    elif dec["cidades"]:
        cidade, conhecida = _canon_cidade(dec["cidades"][-1], ref)
        O.corrigiu("cidade", "", cidade, "cidade extraída do endereço")
    if cidade and not conhecida:
        O.aviso("cidade", cidade, "cidade fora da base de referência: código IBGE e região ficam vazios")

    uf_raw = consertar_texto(r["estado"])
    uf = parse_uf(uf_raw) or (dec["ufs"][-1] if dec["ufs"] else None)
    if uf_raw and uf:
        O.corrigiu("estado", uf_raw, uf, "estado padronizado para a sigla (UF)")
    elif not uf_raw and uf:
        O.corrigiu("estado", "", uf, "estado extraído do endereço")
    elif uf_raw and not uf:
        O.aviso("estado", uf_raw, "estado não reconhecido")
    if not uf and cidade in ref.cidades:
        uf = "SP"
        O.corrigiu("estado", "", uf, "estado deduzido da cidade")

    cep = parse_cep(r["cep"]) or (parse_cep(dec["ceps"][-1]) if dec["ceps"] else None)
    cep_raw = consertar_texto(r["cep"])
    if cep_raw and parse_cep(cep_raw):
        O.corrigiu("cep", cep_raw, cep, "CEP padronizado (00000-000)")
    elif cep_raw and cep:
        O.corrigiu("cep", cep_raw, cep, "CEP inválido na coluna: usado o CEP do endereço")
    elif cep_raw:
        O.aviso("cep", cep_raw, "CEP inválido: gravado vazio")
    elif cep:
        O.corrigiu("cep", "", cep, "CEP extraído do endereço")

    pais_raw = consertar_texto(r["pais"])
    pais = "Brasil" if (not pais_raw or chave(pais_raw) in {"brasil", "brazil", "br", "bra"}) else titulo_pt(pais_raw)
    if pais_raw or r["endereco"]:
        O.corrigiu("pais", pais_raw, pais) if pais_raw else None

    bairro = limpar_bairro(r["bairro"]) or limpar_bairro(dec["bairro"])
    if bairro:
        O.corrigiu("bairro", r["bairro"] if consertar_texto(r["bairro"]) else "", bairro,
                   "bairro padronizado" if consertar_texto(r["bairro"]) else "bairro extraído do endereço")
    logradouro, numero = limpar_logradouro(dec["logradouro"]), limpar_numero(dec["numero"])

    end_raw = consertar_texto(r["endereco"])
    if end_raw:
        if dec["cidades"] and cidade and chave(_canon_cidade(dec["cidades"][0], ref)[0]) != chave(cidade):
            O.corrigiu("endereco", end_raw, "", f"o endereço citava '{dec['cidades'][0]}', mas a cidade informada é "
                       f"'{cidade}': prevaleceu a coluna cidade")
        if not logradouro:
            O.aviso("endereco", end_raw, "não foi possível identificar a rua")
        elif not numero:
            numero = "s/n"
            O.aviso("endereco", end_raw, "número não informado: gravado como 's/n'")
        final = montar_endereco(logradouro, numero, bairro, cidade, uf, cep, pais)
        # troca a mensagem provisória acima (se houve) pelo antes/depois reais
        O.itens = [i for i in O.itens if not (i["campo"] == "endereco" and i["nivel"] == "corrigido" and i["depois"] == "")]
        notas = []
        if len(dec["cidades"]) > 1 or len(dec["ceps"]) > 1:
            notas.append("removida repetição de cidade/UF/CEP/país")
        if dec["cidades"] and cidade and chave(_canon_cidade(dec["cidades"][0], ref)[0]) != chave(cidade):
            notas.append(f"cidade do texto ('{dec['cidades'][0]}') divergia da coluna cidade ('{cidade}')")
        if dec["ceps"] and cep and parse_cep(dec["ceps"][0]) != cep:
            notas.append("CEP do texto divergia da coluna cep")
        O.corrigiu("endereco", end_raw, final, "; ".join(notas) or "endereço padronizado")
    else:
        final = montar_endereco("", "", bairro, cidade, uf, cep, pais) if (cidade or bairro) else ""
        if final:
            O.corrigiu("endereco", "", final, "endereço montado a partir de bairro/cidade/UF/CEP")
        else:
            O.aviso("endereco", "", "sem endereço")
    out["endereco"] = final or None
    out.update(bairro=bairro or None, cidade=cidade or None, estado=uf, pais=pais, cep=cep)

    # --- IBGE e região a partir da cidade (a referência manda) ---
    ibge, reg = None, None
    if cidade in ref.cidades:
        ibge, reg = ref.cidades[cidade][0], ref.cidades[cidade][1]
    for campo, ref_val, bruto in (("codigo_ibge", ibge, parse_int(r["codigo_ibge"])),
                                  ("regiao", reg, consertar_texto(r["regiao"]))):
        if ref_val is not None:
            if bruto not in (None, "") and str(bruto) != str(ref_val):
                O.corrigiu(campo, bruto, ref_val, "valor conferido com a cidade (tabela de referência)")
            elif bruto in (None, ""):
                O.corrigiu(campo, "", ref_val, "preenchido a partir da cidade")
    out["codigo_ibge"], out["regiao"] = ibge, reg

    # --- coordenadas ---
    lat_raw, lon_raw = consertar_texto(r["latitude"]), consertar_texto(r["longitude"])
    lat, lon = parse_coord(lat_raw), parse_coord(lon_raw)
    trocou = False
    if lat is not None and lon is not None:
        if abs(lat) > 34 and abs(lon) <= 34:
            lat, lon, trocou = lon, lat, True
        if lat > 0:
            lat = -lat
        if lon > 0:
            lon = -lon
        if trocou:
            O.corrigiu("latitude", lat_raw, lat, "latitude e longitude estavam invertidas")
            O.corrigiu("longitude", lon_raw, lon, "latitude e longitude estavam invertidas")
    centro = ref.bairros.get((chave(cidade), chave(bairro))) or (
        (ref.cidades[cidade][2], ref.cidades[cidade][3]) if cidade in ref.cidades and ref.cidades[cidade][2] else None)
    valido = lat is not None and lon is not None and -34 <= lat <= 6 and -74 <= lon <= -34
    if valido and centro and centro[0] is not None and distancia_km(lat, lon, *centro) > LIMITE_DISTANCIA_KM:
        O.corrigiu("latitude", lat_raw, "", f"coordenada a mais de {LIMITE_DISTANCIA_KM} km de {cidade}: substituída")
        valido = False
    if valido:
        if not trocou:
            O.corrigiu("latitude", lat_raw, round(lat, 6), "coordenada padronizada")
            O.corrigiu("longitude", lon_raw, round(lon, 6), "coordenada padronizada")
        out["latitude"], out["longitude"] = round(lat, 6), round(lon, 6)
    elif centro and centro[0] is not None:
        out["latitude"], out["longitude"] = round(centro[0], 6), round(centro[1], 6)
        origem = "do bairro" if (chave(cidade), chave(bairro)) in ref.bairros else "da cidade"
        O.corrigiu("latitude", lat_raw, out["latitude"], f"sem coordenada válida: usado o ponto médio {origem}")
        O.corrigiu("longitude", lon_raw, out["longitude"], f"sem coordenada válida: usado o ponto médio {origem}")
    else:
        out["latitude"] = out["longitude"] = None
        O.aviso("latitude", lat_raw, "sem coordenadas: o prospect não aparecerá no mapa")

    q = parse_int(r["qtd_ev"])
    out["qtd_ev"] = q if (q is not None and q >= 0) else 0
    return out


def limpar_evento(r, ref, O):
    out = {}
    # tipo
    tipo_raw = consertar_texto(r["tipo"])
    if not tipo_raw:
        O.erro("tipo", "", "tipo do evento vazio")
        return None
    cand = {chave(t): t for t in TIPOS_EVENTO}
    cand.update({k: v for k, v in TIPO_ALIAS.items()})
    tipo = melhor_candidato(tipo_raw, cand, 0.85)
    if tipo is None:
        tipo = titulo_pt(tipo_raw)
        O.aviso("tipo", tipo_raw, "tipo de evento novo (não consta nos tipos conhecidos)")
    else:
        O.corrigiu("tipo", tipo_raw, tipo, "tipo padronizado")
    out["tipo"] = tipo
    # datas e horas
    for c in ("primeiro_contato", "data_interesse"):
        iso, nota = parse_data(r[c])
        bruto = consertar_texto(r[c])
        if bruto and iso is None:
            (O.erro if c == "data_interesse" else O.aviso)(c, bruto, "data inválida")
        elif bruto:
            O.corrigiu(c, bruto, iso, nota or "data convertida para AAAA-MM-DD")
        if not bruto and c == "data_interesse":
            O.erro(c, "", "data do evento vazia")
        out[c] = iso
    if O.tem_erro:
        return None
    di = out["data_interesse"]
    if not (2010 <= int(di[:4]) <= date.today().year + 5):
        O.aviso("data_interesse", di, "data do evento fora do intervalo esperado (2010 a hoje + 5 anos)")
    if out["primeiro_contato"] and out["primeiro_contato"] > di:
        O.aviso("primeiro_contato", out["primeiro_contato"], "primeiro contato é POSTERIOR à data do evento")
    for c in ("horario_interesse", "duracao"):
        bruto = consertar_texto(r[c])
        h = parse_hora(bruto)
        if bruto and h is None:
            O.aviso(c, bruto, "horário inválido: gravado vazio")
        elif bruto:
            O.corrigiu(c, bruto, h, "horário padronizado (HH:MM:SS)")
        out[c] = h
    # quantidades
    for c in ("qtd_adultos", "qtd_criancas"):
        bruto = consertar_texto(r[c])
        v = parse_int(bruto)
        if bruto and v is None:
            O.aviso(c, bruto, "quantidade inválida: gravada vazia")
        elif v is not None and v < 0:
            O.erro(c, bruto, "quantidade negativa")
        elif bruto:
            O.corrigiu(c, bruto, v, "quantidade convertida para número")
        out[c] = v
    # status
    st_raw = consertar_texto(r["status"])
    cand = {chave(a): k for k, al in STATUS.items() for a in al + [k]}
    status = melhor_candidato(st_raw, cand, 0.82)
    if status is None:
        O.erro("status", st_raw, "status não reconhecido (use: Tornou-se cliente, Em negociação ou Desistência)")
        return None
    O.corrigiu("status", st_raw, status, "status padronizado")
    out["status"] = status
    # dinheiro
    for c in ("valor", "custo_evento"):
        bruto = consertar_texto(r[c])
        v = parse_num(bruto)
        if bruto and v is None:
            O.aviso(c, bruto, "valor monetário inválido: gravado vazio")
        elif v is not None and v < 0:
            O.erro(c, bruto, "valor negativo")
        elif bruto:
            O.corrigiu(c, bruto, v, "valor convertido para número (ponto decimal)")
        out[c] = v
    # pagamento
    pg_raw = consertar_texto(r["pagamento"])
    pg = None
    if pg_raw:
        cand = {chave(a): k for k, al in PAGAMENTOS.items() for a in al + [k]}
        pg = melhor_candidato(pg_raw, cand, 0.85)
        if pg is None:
            pg = titulo_pt(pg_raw)
            O.aviso("pagamento", pg_raw, "forma de pagamento nova: não entra no gráfico de pagamentos do painel")
        else:
            O.corrigiu("pagamento", pg_raw, pg, "forma de pagamento padronizada")
    out["pagamento"] = pg
    if O.tem_erro:
        return None
    # regras de negócio
    if status == "Tornou-se cliente":
        if not out["valor"]:
            O.erro("valor", r["valor"], "evento fechado sem valor (> 0): distorceria a receita do painel")
            return None
        if out["custo_evento"] is None:
            O.aviso("custo_evento", "", "evento fechado sem custo: o lucro ficará superestimado")
        if not pg:
            O.aviso("pagamento", "", "evento fechado sem forma de pagamento")
        if out["qtd_adultos"] is None and out["qtd_criancas"] is None:
            O.aviso("qtd_adultos", "", "evento fechado sem quantidade de convidados")
    if out["valor"] and out["custo_evento"] and out["custo_evento"] > out["valor"]:
        O.aviso("custo_evento", out["custo_evento"], "custo maior que o valor (prejuízo): confira")
    return out


LIMPADORES = {"cardapio": limpar_cardapio, "tema": limpar_tema, "vendedor": limpar_vendedor,
              "prospect": limpar_prospect, "evento": limpar_evento}


# ----------------------------------------------------------------------------
# Duplicidade
# ----------------------------------------------------------------------------
def _dup_existente(tab, d, ref: Referencia):
    if tab == "cardapio":
        return ref.cardapio.get(chave(d["tipo"]))
    if tab == "tema":
        return ref.tema.get(chave(d["nome_tema"]))
    if tab == "vendedor":
        return (ref.vend_email.get(d["email"]) if d["email"] else None) or ref.vend_nome.get(chave(d["nome"]))
    if tab == "prospect":
        for i, email, tel, nasc in ref.prospects.get(chave(d["nome"]), []):
            if (d["email"] and d["email"] == email) or (d["telefone"] and d["telefone"] == tel) or \
               (d["data_nasc"] and d["data_nasc"] == nasc):
                return i
        return None
    if tab == "evento":
        return ref.eventos.get((d["fk_prospect"], d["data_interesse"], d["horario_interesse"] or "", chave(d["tipo"])))
    return None


def _chave_lote(tab, d):
    if tab == "cardapio":
        return chave(d["tipo"])
    if tab == "tema":
        return chave(d["nome_tema"])
    if tab == "vendedor":
        return d["email"] or chave(d["nome"])
    if tab == "prospect":
        return (chave(d["nome"]), d["email"] or d["telefone"] or d["data_nasc"] or "")
    return (d["fk_prospect"], d["data_interesse"], d["horario_interesse"] or "", chave(d["tipo"]))


# ----------------------------------------------------------------------------
# Orquestração
# ----------------------------------------------------------------------------
def analisar(arquivos: dict, ref: Referencia, ignorar_duplicados: bool = True) -> Plano:
    """arquivos: {tabela: (DataFrame com colunas já padronizadas, nome_arquivo)}"""
    plano = Plano()
    mapa = {t: {} for t in TABELAS}          # id do arquivo -> id final
    rejeitados_arq = {t: set() for t in TABELAS}
    usados = {t: set() for t in TABELAS}
    vistos = {t: {} for t in TABELAS}        # chave_lote -> id final
    novos_por_prospect = {}
    tem_eventos = "evento" in arquivos

    for tab in TABELAS:
        if tab not in arquivos:
            continue
        df, nome_arq = arquivos[tab]
        res = ResultadoTabela(tabela=tab, arquivo=nome_arq, lidas=len(df))
        plano.resultados[tab] = res
        pk = PK[tab]
        for pos, raw in enumerate(df.to_dict("records")):
            linha = pos + 2
            O = Ocorr(tab, linha)
            id_arq = parse_int(raw.get(pk))
            bruto = {k: v for k, v in raw.items()}

            def rejeitar(motivo):
                res.ocorrencias.extend(O.itens)
                res.rejeitadas.append({"linha": linha, "motivo": motivo, **bruto})
                if id_arq is not None:
                    rejeitados_arq[tab].add(id_arq)

            d = LIMPADORES[tab](raw, ref, O)
            if d is None:
                rejeitar("; ".join(i["mensagem"] for i in O.itens if i["nivel"] == "erro") or "linha inválida")
                continue

            # ---- chaves estrangeiras (eventos) ----
            if tab == "evento":
                falhou = False
                for fk, pai, obrig in (("fk_prospect", "prospect", True), ("fk_vendedor", "vendedor", False),
                                       ("fk_cardapio", "cardapio", False), ("fk_tema", "tema", False)):
                    v = parse_int(raw.get(fk))
                    bruto_fk = consertar_texto(raw.get(fk))
                    final = None
                    if v is None:
                        if obrig:
                            O.erro(fk, bruto_fk, "evento sem prospect: informe fk_prospect")
                            falhou = True
                    elif v in mapa[pai]:
                        final = mapa[pai][v]
                        if final != v:
                            O.corrigiu(fk, v, final, f"referência ajustada ao novo ID do {pai} deste lote")
                    elif v in rejeitados_arq[pai]:
                        (O.erro if obrig else O.aviso)(fk, v, f"o {pai} {v} foi rejeitado neste lote")
                        falhou = falhou or obrig
                    elif v in ref.ids[pai]:
                        final = v
                    else:
                        if obrig:
                            O.erro(fk, v, f"{pai} {v} não existe no banco nem no arquivo enviado")
                            falhou = True
                        else:
                            O.aviso(fk, v, f"{pai} {v} não existe: campo gravado vazio")
                    d[fk] = final
                if falhou:
                    rejeitar("; ".join(i["mensagem"] for i in O.itens if i["nivel"] == "erro"))
                    continue
                if d["status"] == "Tornou-se cliente":
                    if d["fk_cardapio"] is None:
                        O.aviso("fk_cardapio", "", "evento fechado sem cardápio")
                    if d["fk_vendedor"] is None:
                        O.aviso("fk_vendedor", "", "evento fechado sem vendedor")

            # ---- duplicidade ----
            existente = _dup_existente(tab, d, ref) if ignorar_duplicados else None
            k_lote = _chave_lote(tab, d)
            if ignorar_duplicados and existente is None and k_lote in vistos[tab]:
                existente = vistos[tab][k_lote]
                motivo = "repetida dentro do próprio arquivo"
            else:
                motivo = "já existe no banco"
            if existente is not None:
                res.duplicadas.append({"linha": linha, "motivo": f"{motivo} (ID {existente})", "id_existente": existente})
                res.ocorrencias.extend(O.itens)
                if id_arq is not None:
                    mapa[tab][id_arq] = existente
                continue

            # ---- ID final ----
            if id_arq is not None and id_arq not in ref.ids[tab] and id_arq not in usados[tab] and id_arq > 0:
                novo = id_arq
            else:
                novo = ref.proximo_id(tab, usados[tab])
                if id_arq is not None:
                    O.corrigiu(pk, id_arq, novo, "ID já existia no banco/lote: recebeu um novo ID")
                else:
                    O.corrigiu(pk, "", novo, "ID gerado automaticamente")
            usados[tab].add(novo)
            if id_arq is not None:
                mapa[tab][id_arq] = novo
            vistos[tab][k_lote] = novo
            d[pk] = novo
            if tab == "evento" and d["fk_prospect"] is not None:
                novos_por_prospect[d["fk_prospect"]] = novos_por_prospect.get(d["fk_prospect"], 0) + 1
            res.ocorrencias.extend(O.itens)
            if any(i["nivel"] == "corrigido" for i in O.itens):
                res.linhas_corrigidas += 1
            res.linhas.append(d)

    # ---- qtd_ev: mantém coerente com o número de eventos ----
    if tem_eventos:
        novos_ids = {l["id_prospect"]: l for l in plano.resultados["prospect"].linhas} if "prospect" in plano.resultados else {}
        for pid, n in novos_por_prospect.items():
            if pid in novos_ids:
                antes = novos_ids[pid]["qtd_ev"]
                novos_ids[pid]["qtd_ev"] = n
                if antes != n:
                    plano.resultados["prospect"].ocorrencias.append(dict(
                        tabela="prospect", linha=0, campo="qtd_ev", nivel="corrigido", antes=str(antes), depois=str(n),
                        mensagem=f"qtd_ev recalculado pelos eventos deste lote (prospect {pid})"))
            elif pid in ref.ids["prospect"]:
                plano.ajustes_qtd_ev[pid] = n
        if "prospect" in plano.resultados:
            for pid, l in novos_ids.items():
                if pid not in novos_por_prospect and l["qtd_ev"]:
                    plano.resultados["prospect"].ocorrencias.append(dict(
                        tabela="prospect", linha=0, campo="qtd_ev", nivel="corrigido", antes=str(l["qtd_ev"]), depois="0",
                        mensagem=f"qtd_ev zerado: nenhum evento deste lote pertence ao prospect {pid}"))
                    l["qtd_ev"] = 0
    return plano


def preparar_arquivo(conteudo: bytes, nome: str, tabela: str | None = None):
    """Lê e padroniza um CSV. -> (tabela, df_padronizado, info). tabela=None => detecta."""
    df, info = ler_csv(conteudo)
    if df.empty:
        return None, df, {**info, "erro": "arquivo vazio"}
    tab = tabela or detectar_tabela(df.columns, nome)
    if tab is None:
        return None, df, {**info, "erro": "não foi possível identificar a tabela deste arquivo"}
    padr, ignoradas, ausentes = renomear_colunas(df, tab)
    info.update(ignoradas=ignoradas, ausentes=ausentes)
    return tab, padr, info
