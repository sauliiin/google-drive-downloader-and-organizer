#!/usr/bin/env python3
"""
Organiza PDFs de votos dos relatores por lei (DISPOSITIVO LEGAL TRANSGREDIDO).

Fluxo:
1. Lê assuntos.csv para mapear protocolo -> lista de autos
2. Faz login no SIF (sif-piloto.pbh.gov.br) e consulta cada auto
3. Extrai a lei do campo DISPOSITIVO LEGAL TRANSGREDIDO (ex.: LEI 11181/19)
4. Copia o PDF do protocolo para a pasta nomeada com a lei
5. Se todos os autos de um protocolo referem-se à mesma lei, copia apenas uma vez;
   se houver leis distintas, copia para cada pasta de lei correspondente
"""

from __future__ import annotations

import csv
import io
import re
import shutil
import sys
import time
from pathlib import Path

try:
    import requests
    from bs4 import BeautifulSoup
    import pdfplumber
except ImportError:
    print("Instale dependências:")
    print("  python3 -m pip install requests beautifulsoup4 pdfplumber --user --break-system-packages")
    sys.exit(1)

# ---------------------------------------------------------------------------
# Configurações
# ---------------------------------------------------------------------------
SIF_BASE = "https://sif-piloto.pbh.gov.br"
LOGIN_URL = f"{SIF_BASE}/Login.php?comp=1&ccsForm=Login"
AUTO_URL = f"{SIF_BASE}/MostraAuto.php"
LOGIN_USER = "REMOVIDO"
LOGIN_PASS = "REMOVIDO"

import argparse as _argparse

_parser = _argparse.ArgumentParser()
_parser.add_argument("--csv", default="assuntos.csv")
_parser.add_argument("--pdf-dir", default="votos_relatores_pdfs")
_parser.add_argument("--output-dir", default="pdfs_por_lei")
_parser.add_argument("--start-index", type=int, default=1)
_args, _ = _parser.parse_known_args()

CSV_FILE = Path(_args.csv)
PDF_DIR = Path(_args.pdf_dir)
OUTPUT_DIR = Path(_args.output_dir)
START_INDEX = max(1, _args.start_index)

# Pausa entre requisições para não sobrecarregar o servidor (segundos)
REQUEST_DELAY = 1.0

# ---------------------------------------------------------------------------
# Regex
# ---------------------------------------------------------------------------
# Auto number: 8-14 dígitos + 2 letras maiúsculas (ex.: 20230059375AI)
AUTO_RE = re.compile(r"\b(\d{8,14})([A-Z]{2})\b")

# Lei no campo Dispositivo: LEI + número/ano (ex.: LEI 11181/19 ou LEI 9725/09)
LEI_RE = re.compile(r"LEI\s+\d+[\./]\d+", re.IGNORECASE)


def normaliza_protocolo(protocolo: str) -> str:
    """Normaliza separadores para comparação com nomes de arquivo."""
    return re.sub(r"[_/]", "_", protocolo.strip())


def sanitizar_nome(nome: str) -> str:
    """Remove caracteres inválidos em nomes de pasta/arquivo."""
    return re.sub(r'[\\/:*?"<>|]', "_", nome)


# ---------------------------------------------------------------------------
# Login e sessão HTTP
# ---------------------------------------------------------------------------
def criar_sessao_autenticada() -> requests.Session | None:
    session = requests.Session()
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/120 Safari/537.36"
    })
    try:
        resp = session.post(
            LOGIN_URL,
            data={"login": LOGIN_USER, "password": LOGIN_PASS, "Button_DoLogin": "Login"},
            timeout=30,
        )
        resp.raise_for_status()
    except Exception as e:
        print(f"Erro ao fazer login: {e}")
        return None

    if "Demandas.php" in resp.url or "PHPSESSID" in session.cookies:
        print(f"Login realizado. URL: {resp.url}")
        return session

    print(f"Login pode ter falhado. URL após login: {resp.url}")
    return session


# ---------------------------------------------------------------------------
# Consulta de auto
# ---------------------------------------------------------------------------
def extrair_pdf_bytes(content: bytes) -> bytes | None:
    """
    O servidor envolve o PDF em um cabeçalho HTML mínimo.
    Localiza o início real do PDF (%PDF) e retorna só essa parte.
    """
    idx = content.find(b"%PDF")
    if idx == -1:
        return None
    return content[idx:]


def consultar_auto(session: requests.Session, idn: str, tipo: str) -> str | None:
    """Retorna a lei do campo DISPOSITIVO LEGAL TRANSGREDIDO, ou None."""
    try:
        resp = session.get(
            AUTO_URL,
            params={"Idn_Doct_Lavr": idn, "Tip_Auto": tipo},
            timeout=30,
        )
        resp.raise_for_status()
    except Exception as e:
        print(f"    Erro HTTP ao consultar {idn}{tipo}: {e}")
        return None

    pdf_bytes = extrair_pdf_bytes(resp.content)
    if pdf_bytes is None:
        # Resposta é HTML puro — pode ser erro ou auto não encontrado
        soup = BeautifulSoup(resp.content, "lxml")
        msg = soup.get_text(" ", strip=True)[:200]
        print(f"    {idn}{tipo}: resposta não é PDF — {msg}")
        return None

    try:
        with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
            texto = "\n".join(p.extract_text() or "" for p in pdf.pages)
    except Exception as e:
        print(f"    {idn}{tipo}: erro ao ler PDF — {e}")
        return None

    idx = texto.upper().find("DISPOSITIVO LEGAL TRANSGREDIDO")
    if idx == -1:
        return None

    trecho = texto[idx: idx + 400]
    m = LEI_RE.search(trecho)
    if m:
        return re.sub(r"\s+", " ", m.group(0).upper()).strip()
    return None


# ---------------------------------------------------------------------------
# Mapeamento protocolo -> PDFs
# ---------------------------------------------------------------------------
PROTOCOLO_RE = re.compile(r"31\.\d{6,10}(?:[_\-/]?\d{4})[-_]\d{2}")


def _protocolo_do_nome(nome: str) -> str | None:
    m = PROTOCOLO_RE.search(nome)
    return m.group(0) if m else None


def _protocolo_do_conteudo(pdf: Path) -> str | None:
    try:
        with pdfplumber.open(pdf) as doc:
            texto = "\n".join(p.extract_text() or "" for p in doc.pages[:3])
        m = PROTOCOLO_RE.search(texto)
        return m.group(0) if m else None
    except Exception:
        return None


def construir_mapa_pdfs(pdf_dir: Path) -> dict[str, list[Path]]:
    """
    Indexa PDFs pelo protocolo normalizado.
    Tenta primeiro extrair do nome do arquivo; se não encontrar,
    lê o conteúdo do PDF (primeiras 3 páginas).
    """
    mapa: dict[str, list[Path]] = {}
    pdfs = list(pdf_dir.rglob("*.pdf"))
    print(f"  Indexando {len(pdfs)} PDFs...", flush=True)
    sem_protocolo = 0
    for i, pdf in enumerate(pdfs, 1):
        if i % 200 == 0:
            print(f"  [{i}/{len(pdfs)}] indexados...", flush=True)
        protocolo = _protocolo_do_nome(pdf.name) or _protocolo_do_conteudo(pdf)
        if protocolo:
            chave = normaliza_protocolo(protocolo)
            mapa.setdefault(chave, []).append(pdf)
        else:
            sem_protocolo += 1
    print(f"  Protocolos únicos: {len(mapa)} | Sem protocolo: {sem_protocolo}")
    return mapa


# ---------------------------------------------------------------------------
# Parse do CSV
# ---------------------------------------------------------------------------
def ler_csv(csv_file: Path) -> list[tuple[str, str]]:
    """Retorna lista de (protocolo, assunto) — sem duplicatas exatas."""
    vistos: set[tuple[str, str]] = set()
    resultado: list[tuple[str, str]] = []
    with csv_file.open(encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            protocolo = row.get("protocolo", "").strip()
            assunto = row.get("assunto", "").strip()
            par = (protocolo, assunto)
            if protocolo and par not in vistos:
                vistos.add(par)
                resultado.append(par)
    return resultado


def extrair_autos(assunto: str) -> list[tuple[str, str]]:
    """Extrai lista de (idn, tipo) do texto do assunto."""
    return AUTO_RE.findall(assunto)


# ---------------------------------------------------------------------------
# Cópia de PDF
# ---------------------------------------------------------------------------
def copiar_pdf(pdf: Path, lei: str, output_dir: Path) -> Path | None:
    pasta_lei = output_dir / sanitizar_nome(lei)
    pasta_lei.mkdir(parents=True, exist_ok=True)
    destino = pasta_lei / pdf.name
    if not destino.exists():
        try:
            shutil.copy2(pdf, destino)
        except FileNotFoundError:
            return None
    return destino


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> int:
    if not CSV_FILE.exists():
        print(f"Arquivo {CSV_FILE} não encontrado. Execute a partir do diretório do projeto.")
        return 1
    if not PDF_DIR.exists():
        print(f"Diretório {PDF_DIR} não encontrado.")
        return 1

    OUTPUT_DIR.mkdir(exist_ok=True)

    print("Lendo assuntos.csv...")
    registros = ler_csv(CSV_FILE)
    print(f"  {len(registros)} entradas únicas encontradas.\n")

    print("Indexando PDFs locais...")
    mapa_pdfs = construir_mapa_pdfs(PDF_DIR)
    print(f"  {sum(len(v) for v in mapa_pdfs.values())} PDFs indexados em {len(mapa_pdfs)} protocolos.\n")

    print("Iniciando sessão no SIF...")
    session = criar_sessao_autenticada()
    if session is None:
        return 1
    print()

    # Cache: chave_auto -> lei (ou None se não encontrada)
    cache_auto: dict[str, str | None] = {}

    copiados = 0
    sem_auto = 0
    sem_pdf = 0
    sem_lei = 0

    total = len(registros)
    for i, (protocolo, assunto) in enumerate(registros, 1):
        if i < START_INDEX:
            continue

        print(f"[{i}/{total}] {protocolo}")

        if not assunto:
            print("  Assunto vazio, pulando.")
            sem_auto += 1
            continue

        autos = extrair_autos(assunto)
        if not autos:
            print(f"  Nenhum auto no assunto: {assunto[:80]}")
            sem_auto += 1
            continue

        print(f"  Autos: {[idn + tipo for idn, tipo in autos]}")

        # Consulta leis de cada auto (com cache para não repetir)
        leis: set[str] = set()
        for idn, tipo in autos:
            chave = f"{idn}{tipo}"
            if chave in cache_auto:
                lei = cache_auto[chave]
            else:
                time.sleep(REQUEST_DELAY)
                lei = consultar_auto(session, idn, tipo)
                cache_auto[chave] = lei

            if lei:
                print(f"    {chave} -> {lei}")
                leis.add(lei)
            else:
                print(f"    {chave} -> lei não encontrada")

        if not leis:
            print("  Sem leis identificadas para este protocolo.")
            sem_lei += 1
            continue

        # Localiza PDFs do protocolo
        chave_protocolo = normaliza_protocolo(protocolo)
        pdfs = mapa_pdfs.get(chave_protocolo, [])
        if not pdfs:
            print(f"  PDF não encontrado localmente para: {protocolo}")
            sem_pdf += 1
            continue

        # Copia para cada lei distinta encontrada nos autos do protocolo
        for lei in sorted(leis):
            for pdf in pdfs:
                destino = copiar_pdf(pdf, lei, OUTPUT_DIR)
                if destino is None:
                    print(f"  PDF ausente ao copiar: {pdf}")
                    sem_pdf += 1
                    continue
                print(f"  -> {destino.relative_to(OUTPUT_DIR.parent)}")
                copiados += 1

    print(f"\n{'=' * 60}")
    print(f"PDFs copiados       : {copiados}")
    print(f"Sem autos no assunto: {sem_auto}")
    print(f"PDF local não achado: {sem_pdf}")
    print(f"Lei não identificada: {sem_lei}")
    print(f"Saída               : {OUTPUT_DIR.resolve()}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
