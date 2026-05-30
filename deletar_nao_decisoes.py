#!/usr/bin/env python3
"""
Deleta de pdfs_por_lei/ todos os arquivos listados em nao_decisoes.txt.
"""
from pathlib import Path

LISTA = Path("/mnt/Saulin/Google Drive Downloader/nao_decisoes.txt")

deletados = 0
ausentes = 0
erros = 0

with open(LISTA) as f:
    for linha in f:
        linha = linha.strip()
        if not linha or linha.startswith("#"):
            continue
        partes = linha.split("\t", 1)
        caminho = Path(partes[-1])
        if not caminho.exists():
            ausentes += 1
            continue
        try:
            caminho.unlink()
            deletados += 1
            if deletados % 500 == 0:
                print(f"  {deletados} deletados...", flush=True)
        except Exception as e:
            print(f"ERRO: {caminho}: {e}")
            erros += 1

print(f"\nConcluído: {deletados} deletados | {ausentes} já ausentes | {erros} erros")

import shutil
VOTOS = Path("/mnt/Saulin/Google Drive Downloader/votos_relatores_pdfs")
if VOTOS.exists():
    shutil.rmtree(VOTOS)
    print(f"Pasta removida: {VOTOS}")
