#!/usr/bin/env python3
"""
Levanta PDFs que NÃO contêm "DISPOSITIVO DA DECISÃO/DECISAO"
e/ou têm "ata" ou "pauta" no nome do arquivo.
Grava resultado em /tmp/nao_decisoes.txt
"""
import subprocess, re, sys
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading

PASTAS = [
    Path("/mnt/Saulin/Google Drive Downloader/pdfs_por_lei/1a_instancia"),
    Path("/mnt/Saulin/Google Drive Downloader/pdfs_por_lei/2a_instancia"),
]
SAIDA = Path("/tmp/nao_decisoes.txt")
WORKERS = 60

TERMO = re.compile(r"DISPOSITIVO DA DECIS[AÃ]O", re.IGNORECASE)
NOME_FLAG = re.compile(r"\b(ata|pauta)\b", re.IGNORECASE)

lock = threading.Lock()
total = 0
processados = 0

def verificar(pdf: Path) -> tuple[str, str] | None:
    """Retorna (caminho, motivo) se NÃO for decisão, None se for decisão."""
    nome = pdf.name
    motivos = []

    # 1) nome suspeito
    if NOME_FLAG.search(nome):
        motivos.append("nome:ata/pauta")

    # 2) texto sem dispositivo da decisão
    try:
        r = subprocess.run(
            ["pdftotext", "-q", str(pdf), "-"],
            capture_output=True, timeout=30
        )
        texto = r.stdout.decode("utf-8", errors="ignore")
        if not TERMO.search(texto):
            motivos.append("sem_dispositivo")
    except Exception as e:
        motivos.append(f"erro:{e}")

    if motivos:
        return str(pdf), "|".join(motivos)
    return None

pdfs = []
for p in PASTAS:
    pdfs.extend(p.rglob("*.pdf"))
total = len(pdfs)
print(f"Total de PDFs: {total}", flush=True)

resultados = []
with ThreadPoolExecutor(max_workers=WORKERS) as ex:
    futuros = {ex.submit(verificar, pdf): pdf for pdf in pdfs}
    for i, fut in enumerate(as_completed(futuros), 1):
        res = fut.result()
        if res:
            resultados.append(res)
        if i % 500 == 0 or i == total:
            print(f"  {i}/{total} ({100*i//total}%) — encontrados: {len(resultados)}", flush=True)

resultados.sort()
with open(SAIDA, "w") as f:
    f.write(f"# PDFs sem 'DISPOSITIVO DA DECISÃO' ou com 'ata/pauta' no nome\n")
    f.write(f"# Total analisado: {total} | Não-decisões: {len(resultados)}\n\n")
    for caminho, motivo in resultados:
        f.write(f"{motivo}\t{caminho}\n")

print(f"\nConcluído. {len(resultados)} arquivos gravados em {SAIDA}")
