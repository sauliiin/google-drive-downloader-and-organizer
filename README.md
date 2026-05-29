# Pipeline unificado paralelo — `baixar_e_organizar.py`

Script principal que faz tudo de uma vez em **3 estágios paralelos**: indexa pastas do Drive, baixa os PDFs, extrai autos, consulta a lei no SIF e organiza em pastas — simultaneamente.

## Como rodar

```bash
cd "/mnt/Saulin/Google Drive Downloader"
nohup python3 baixar_e_organizar.py --index-workers 30 --download-workers 25 --organize-workers 12 --sif-rate 4.0 > baixar_e_organizar.log 2>&1 &
tail -f baixar_e_organizar.log
```

Padrões conservadores (sem flags):

```bash
nohup python3 baixar_e_organizar.py > baixar_e_organizar.log 2>&1 &
```

## Arquitetura

Pipeline de 3 estágios com filas entre eles — todos rodam em paralelo desde o início:

```
[30 index workers]  →  download_queue  →  [25 download workers]  →  organize_queue  →  [12 organize workers]
  lista pastas           fila de PDFs        baixa do Drive            fila prontos       SIF + copia por lei
```

Assim que uma pasta é indexada, seus PDFs entram em download. Assim que um PDF chega ao disco, entra em organização. Nenhum estágio espera o anterior terminar.

## Opções

| Flag | Padrão | Descrição |
|------|--------|-----------|
| `--index-workers N` | 20 | Workers de indexação do Drive |
| `--download-workers N` | 10 | Downloads paralelos |
| `--organize-workers N` | 8 | Organizadores paralelos (pdfplumber + SIF + cópia) |
| `--sif-rate N` | 2.0 | Consultas SIF por segundo (rate-limit global) |
| `--instancia 1\|2\|ambas` | ambas | Qual instância processar |
| `--so-download` | — | Só baixa, sem consultar SIF |
| `--output PASTA` | votos_relatores_pdfs | Onde salvar os PDFs brutos |
| `--lei-output PASTA` | pdfs_por_lei | Onde organizar por lei |
| `--credentials CAMINHO` | credentials.json | JSON OAuth do Google |
| `--token CAMINHO` | token.json | Token OAuth local |

## Display em tempo real (atualiza a cada 3s)

```
---------- [10:45:38] ----------
Pastas indexadas :  638 / 638
PDFs descobertos : 16392
Baixados         :  16392  (36 novos + 16356 já tinham)

Progresso geral  :   7376 / 16392  (45.0%)
Autos verificados:  29451 / 29519  (99.8%)

Fila download    :    0  |  Fila organizar: 9016
Organizados      :   6744  |  Sem lei: 632  |  Erros: 0

   1929  1ª  LEI 8616/03
   1877  1ª  LEI 9725/09
   1097  1ª  LEI 11181/19
```

## Saída

```
votos_relatores_pdfs/          ← PDFs brutos organizados por pasta do Drive
  1a_instancia/
    SESSÃO 001 - abcd1234/
      arquivo.pdf
  2a_instancia/
    Votos dos Relatores - efgh5678/
      arquivo.pdf

pdfs_por_lei/                  ← PDFs copiados por lei identificada no SIF
  1a_instancia/
    LEI 9725_09/
    LEI 8616_03/
  2a_instancia/
    LEI 11181_19/
```

## Acompanhar progresso

```bash
# Log completo
tail -f baixar_e_organizar.log

# Só progresso e leis
tail -f baixar_e_organizar.log | grep -E "Progresso|Organizados|LEI |^---"

# Snapshot rápido
tail -30 baixar_e_organizar.log

# Contar PDFs em disco
find votos_relatores_pdfs -name "*.pdf" | wc -l
find pdfs_por_lei -name "*.pdf" | wc -l
```

## Observações

- Arquivos já baixados com o mesmo tamanho são pulados automaticamente (retomada segura).
- PDFs sem auto de infração identificável ficam em `sem_lei` na contagem, sem serem copiados.
- O SIF tem rate-limit **global** entre todos os organize workers — aumentar workers não aumenta req/s além do `--sif-rate`.
- Na primeira execução, o navegador abre para autorizar o Google Drive (permissão somente leitura).

---

# Filtros de pasta

- **1ª instância** — pastas `SESSÃO NNN` onde NNN está entre 001 e 449 (inclui sessões extraordinárias).
- **2ª instância** — pastas com variações de "Votos dos Relatores" (grafias com erro incluídas).

Ambos os filtros estão em `baixar_e_organizar.py` nas funções `is_1a()` e `is_2a()`.

---

# Scripts auxiliares (legado)

Estes scripts foram substituídos pelo pipeline unificado `baixar_e_organizar.py`, mas ainda funcionam de forma independente:

| Script | Função |
|--------|--------|
| `download_drive_pdfs.py` | Só baixa os PDFs (sem organizar) |
| `extract_assuntos.py` | Extrai protocolos/assuntos dos PDFs para `assuntos.csv` |
| `organizar_por_lei.py` | Lê `assuntos.csv`, consulta SIF e copia por lei |

---

# Preparação (primeira vez)

```bash
cd "/mnt/Saulin/Google Drive Downloader/"
python3 -m pip install -r requirements.txt
```

Coloque o arquivo OAuth do Google Cloud com o nome `credentials.json` nesta pasta. Na primeira execução, o navegador abre para autenticação.
