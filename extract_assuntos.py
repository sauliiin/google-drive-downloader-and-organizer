#!/usr/bin/env python3
"""Extrai número de protocolo e campo 'Assunto' de PDFs de votos dos relatores."""

from __future__ import annotations

import argparse
import csv
import re
import sys
from pathlib import Path

try:
    import pdfplumber
except ImportError:
    print("Instale pdfplumber: pip install pdfplumber", file=sys.stderr)
    sys.exit(1)

# Protocolo: 31.XXXXXXXX_YYYY-NN  /  31.XXXXXXXXYYYY-NN  /  31.XXXXXXXX-YYYY-NN
PROTOCOLO_RE = re.compile(r"31\.\d{6,10}(?:[_\-/]?\d{4})-\d{2}")

# Assunto: captura até linha em branco ou próxima label de campo
ASSUNTO_RE = re.compile(
    r"Assunto\s*[:\-]\s*"
    r"(.+?)"
    r"(?=\n[ \t]*\n"
    r"|\n[ \t]*(?:CPF|CNPJ|LOCAL|Relat[oó]rio|Data\b|Ref\.\s|Senhor|RELAT)"
    r"|\Z)",
    re.IGNORECASE | re.DOTALL,
)


def extract_text(pdf_path: Path, max_pages: int = 3) -> str:
    with pdfplumber.open(pdf_path) as pdf:
        return "\n".join(page.extract_text() or "" for page in pdf.pages[:max_pages])


def extract_protocolo(filename: str, text: str) -> str:
    m = PROTOCOLO_RE.search(filename)
    if m:
        return m.group(0)
    m = PROTOCOLO_RE.search(text)
    if m:
        return m.group(0)
    return ""


def extract_assunto(text: str) -> str:
    m = ASSUNTO_RE.search(text)
    if not m:
        return ""
    return " ".join(m.group(1).split())


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Extrai protocolo e assunto de PDFs de votos dos relatores."
    )
    parser.add_argument("--input", default="votos_relatores_pdfs")
    parser.add_argument("--output", default="assuntos.csv")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    pdf_dir = Path(args.input)
    output_csv = Path(args.output)

    pdfs = sorted(pdf_dir.rglob("*.pdf"))
    if not pdfs:
        print(f"Nenhum PDF encontrado em {pdf_dir}")
        return 1

    print(f"Processando {len(pdfs)} PDFs...", flush=True)

    found = skipped = errors = 0

    with output_csv.open("w", newline="", encoding="utf-8-sig") as fh:
        writer = csv.writer(fh)
        writer.writerow(["protocolo", "assunto"])

        for i, pdf_path in enumerate(pdfs, 1):
            print(f"[{i}/{len(pdfs)}] {pdf_path.name} ... ", end="", flush=True)
            try:
                text = extract_text(pdf_path)
                protocolo = extract_protocolo(pdf_path.name, text)
                assunto = extract_assunto(text)

                if not protocolo and not assunto:
                    print("sem protocolo e sem assunto")
                    skipped += 1
                    continue

                writer.writerow([protocolo, assunto])
                print(f"{protocolo or '(sem protocolo)'} | {assunto[:60] or '(sem assunto)'}")
                found += 1

            except Exception as exc:
                print(f"ERRO: {exc}")
                errors += 1

    print(f"\nResultados salvos em: {output_csv}")
    print(f"Linhas gravadas : {found}")
    print(f"Sem dados       : {skipped}")
    print(f"Erros           : {errors}")

    return 0 if not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
