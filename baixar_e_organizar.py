#!/usr/bin/env python3
"""
Pipeline contínuo de 3 estágios rodando simultaneamente:

  [index workers]  →  download_queue  →  [download workers]  →  organize_queue  →  [organize workers]
   lista pastas         fila de PDFs        baixa do Drive         fila prontos        SIF + copia por lei

Assim que uma pasta é indexada, seus PDFs entram na fila de download.
Assim que um PDF é baixado, entra na fila de organização.
Os 3 estágios ocorrem em paralelo desde o início.
"""

from __future__ import annotations

import argparse
import io
import queue
import re
import shutil
import sqlite3
import sys
import threading
import time
import unicodedata
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

try:
    import requests
    import pdfplumber
    HAS_PDF_DEPS = True
except ImportError:
    HAS_PDF_DEPS = False

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaIoBaseDownload


# =============================================================================
# Configuração
# =============================================================================

SCOPES       = ["https://www.googleapis.com/auth/drive.readonly"]
FOLDER_MIME  = "application/vnd.google-apps.folder"
PDF_MIME     = "application/pdf"

SIF_BASE  = "https://sif-piloto.pbh.gov.br"
LOGIN_URL = f"{SIF_BASE}/Login.php?comp=1&ccsForm=Login"
AUTO_URL  = f"{SIF_BASE}/MostraAuto.php"
LOGIN_USER = "REMOVIDO"
LOGIN_PASS = "REMOVIDO"

AUTO_RE = re.compile(r"\b(\d{8,14})([A-Z]{2})\b")
LEI_RE  = re.compile(r"LEI\s+\d+[\./]\d+", re.IGNORECASE)

_SENTINEL = object()   # sinaliza fim de fila para os workers


# =============================================================================
# Cache SQLite
# =============================================================================

class CacheDB:
    """
    Dois caches persistentes em SQLite:
      - arquivos: índice do Drive (evita reindexar a cada execução)
      - sif_cache: resultado SIF por file_id (evita re-rodar pdfplumber + SIF)
    Thread-safe via lock de escrita; leituras usam conexão por thread.
    """

    def __init__(self, path: Path):
        self._path = str(path)
        self._wlock = threading.Lock()
        self._local = threading.local()
        with self._conn() as con:
            con.executescript("""
                CREATE TABLE IF NOT EXISTS arquivos (
                    file_id     TEXT PRIMARY KEY,
                    file_name   TEXT NOT NULL,
                    file_size   TEXT,
                    destination TEXT NOT NULL,
                    instancia   TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS sif_cache (
                    file_id     TEXT PRIMARY KEY,
                    leis        TEXT   -- JSON list; NULL = sem lei
                );
            """)

    def _conn(self) -> sqlite3.Connection:
        if not getattr(self._local, "con", None):
            self._local.con = sqlite3.connect(self._path, check_same_thread=False)
            self._local.con.execute("PRAGMA journal_mode=WAL")
        return self._local.con

    # --- índice ---

    def save_arquivo(self, item: "DownloadItem") -> None:
        with self._wlock:
            self._conn().execute(
                "INSERT OR IGNORE INTO arquivos VALUES (?,?,?,?,?)",
                (item.file_id, item.file_name, item.file_size,
                 str(item.destination), item.instancia),
            )
            self._conn().commit()

    def load_arquivos(self) -> list["DownloadItem"]:
        rows = self._conn().execute(
            "SELECT file_id, file_name, file_size, destination, instancia FROM arquivos"
        ).fetchall()
        return [DownloadItem(r[0], r[1], r[2], Path(r[3]), r[4]) for r in rows]

    def count_arquivos(self) -> int:
        return self._conn().execute("SELECT COUNT(*) FROM arquivos").fetchone()[0]

    def clear_arquivos(self) -> None:
        with self._wlock:
            self._conn().execute("DELETE FROM arquivos")
            self._conn().commit()

    # --- cache SIF ---

    def get_sif(self, file_id: str) -> tuple[bool, list[str]]:
        """Retorna (encontrado, leis). leis=[] significa sem lei."""
        row = self._conn().execute(
            "SELECT leis FROM sif_cache WHERE file_id=?", (file_id,)
        ).fetchone()
        if row is None:
            return False, []
        import json
        return True, (json.loads(row[0]) if row[0] else [])

    def save_sif(self, file_id: str, leis: list[str]) -> None:
        import json
        with self._wlock:
            self._conn().execute(
                "INSERT OR REPLACE INTO sif_cache VALUES (?,?)",
                (file_id, json.dumps(leis) if leis else None),
            )
            self._conn().commit()

    def clear_sif(self) -> None:
        with self._wlock:
            self._conn().execute("DELETE FROM sif_cache")
            self._conn().commit()


# =============================================================================
# Filtros de pasta
# =============================================================================

def _norm(v: str) -> str:
    d = unicodedata.normalize("NFKD", v)
    return re.sub(r"\s+", " ", "".join(c for c in d if not unicodedata.combining(c)).casefold()).strip()

_2A = {_norm(n) for n in {
    "voto dos relatores","votos dos relatores","voto de relatores","votos de relatores",
    "voto relatores","votos relatores","voto dos relatores(as)","votos dos relatores(as)",
    "voto dos relatres","votos dos relatres","voto das relatoras","votos das relatoras","votos relatoras",
}}

def is_2a(name: str) -> bool:
    n = _norm(name)
    return n in _2A or (bool(re.search(r"\bvotos?\b", n)) and any(
        t in n for t in ("relator","relatores","relatora","relatoras","relatres")))

_1A_RE = re.compile(r"^sessao[^\d]+(\d{3})\b")
def is_1a(name: str) -> bool:
    m = _1A_RE.match(_norm(name))
    return bool(m) and 1 <= int(m.group(1)) <= 449


# =============================================================================
# Dataclasses
# =============================================================================

@dataclass
class DownloadItem:
    file_id:   str
    file_name: str
    file_size: str | None
    destination: Path
    instancia: str


@dataclass
class Stats:
    _lock:       threading.Lock  = field(default_factory=threading.Lock)
    total:       int = 0          # cresce conforme indexação descobre PDFs
    indexed:     int = 0          # pastas-raiz concluídas
    downloaded:  int = 0
    skipped:     int = 0
    organized:    int = 0
    sem_lei:      int = 0
    autos_total:  int = 0   # autos encontrados nos PDFs
    autos_done:   int = 0   # autos consultados no SIF (cache hit ou query nova)
    errors:       list[str] = field(default_factory=list)
    lei_counter:  Counter   = field(default_factory=Counter)

    def inc(self, attr: str, by: int = 1):
        with self._lock:
            setattr(self, attr, getattr(self, attr) + by)

    def add(self, attr: str, by: int = 1):
        self.inc(attr, by)

    def add_error(self, msg: str):
        with self._lock:
            self.errors.append(msg)

    def add_lei(self, lei: str, instancia: str):
        with self._lock:
            self.lei_counter[f"{instancia}/{lei}"] += 1

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "total":       self.total,
                "indexed":     self.indexed,
                "downloaded":  self.downloaded,
                "skipped":     self.skipped,
                "organized":   self.organized,
                "sem_lei":     self.sem_lei,
                "autos_total": self.autos_total,
                "autos_done":  self.autos_done,
                "errors":      len(self.errors),
                "lei":         list(self.lei_counter.most_common(12)),
            }


# =============================================================================
# Utilitários
# =============================================================================

def _san(v: str, fb: str = "sem_nome") -> str:
    v = unicodedata.normalize("NFC", v).strip()
    v = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", v)
    v = re.sub(r"\s+", " ", v).strip(" .")
    return v or fb

def _san_dir(v: str) -> str:
    return re.sub(r'[\\/:*?"<>|]', "_", v)

def _eq(v: str) -> str:
    return v.replace("\\","\\\\").replace("'","\\'")

def _skip(path: Path, size: str | None) -> bool:
    if not path.exists() or not size:
        return False
    try:
        return path.stat().st_size == int(size)
    except (OSError, ValueError):
        return False

def _iter(service, query: str, fields: str) -> Iterable[dict]:
    token = None
    while True:
        r = service.files().list(
            q=query, spaces="drive",
            fields=f"nextPageToken,files({fields})",
            pageSize=1000, pageToken=token,
            supportsAllDrives=True, includeItemsFromAllDrives=True,
        ).execute()
        yield from r.get("files", [])
        token = r.get("nextPageToken")
        if not token:
            break

def _resolve(item: dict) -> dict:
    d = item.get("shortcutDetails") or {}
    tid, tmime = d.get("targetId"), d.get("targetMimeType")
    if not tid or not tmime:
        return item
    return {**item, "id": tid, "mimeType": tmime, "name": item.get("name") or tid}

def _unique(path: Path, seen: set[Path]) -> Path:
    if not path.exists() and path not in seen:
        return path
    for i in range(1, 10_000):
        c = path.with_name(f"{path.stem} ({i}){path.suffix}")
        if not c.exists() and c not in seen:
            return c
    raise RuntimeError(f"Sem nome único: {path}")


# =============================================================================
# Autenticação
# =============================================================================

def _load_creds(creds_path: Path, token_path: Path) -> Credentials:
    if not creds_path.exists():
        raise FileNotFoundError(f"{creds_path} não encontrado.")
    creds = None
    if token_path.exists():
        creds = Credentials.from_authorized_user_file(str(token_path), SCOPES)
    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            flow = InstalledAppFlow.from_client_secrets_file(str(creds_path), SCOPES)
            creds = flow.run_local_server(port=0)
        token_path.write_text(creds.to_json(), encoding="utf-8")
    return creds

def _new_service(token_path: Path):
    """Service Drive independente por thread."""
    creds = Credentials.from_authorized_user_file(str(token_path), SCOPES)
    return build("drive", "v3", credentials=creds)


# =============================================================================
# Estágio 1 — Index worker
# Cada worker recebe uma pasta-raiz, lista seus PDFs recursivamente
# e os coloca diretamente na download_queue.
# =============================================================================

def index_worker(
    token_path:    Path,
    folder:        dict,
    folder_dest:   Path,
    instancia:     str,
    download_queue: "queue.Queue",
    seen_files:    set[str],
    seen_lock:     threading.Lock,
    planned:       set[Path],
    planned_lock:  threading.Lock,
    stats:         Stats,
    db:            "CacheDB | None" = None,
) -> None:
    service = _new_service(token_path)
    _recurse(service, folder["id"], folder_dest, instancia,
             seen_files, seen_lock, planned, planned_lock,
             stats, download_queue, db)
    stats.inc("indexed")


def _recurse(
    service, folder_id: str, local_dir: Path, instancia: str,
    seen_files: set[str], seen_lock: threading.Lock,
    planned: set[Path], planned_lock: threading.Lock,
    stats: Stats, download_queue: "queue.Queue",
    db: "CacheDB | None" = None,
) -> None:
    try:
        children = list(_iter(
            service,
            f"('{_eq(folder_id)}' in parents) and (trashed=false)",
            "id,name,mimeType,size,shortcutDetails",
        ))
    except HttpError as exc:
        stats.add_error(f"Listar {folder_id}: {exc}")
        return

    for raw in children:
        c = _resolve(raw)
        cid  = c.get("id")
        if not cid:
            continue
        cname = _san(c.get("name", cid))
        cmime = c.get("mimeType")

        if cmime == FOLDER_MIME:
            _recurse(service, cid, local_dir / cname, instancia,
                     seen_files, seen_lock, planned, planned_lock,
                     stats, download_queue, db)
            continue

        if cmime != PDF_MIME:
            continue

        with seen_lock:
            if cid in seen_files:
                continue
            seen_files.add(cid)

        fname = cname if cname.casefold().endswith(".pdf") else f"{cname}.pdf"
        dest  = local_dir / fname

        if _skip(dest, c.get("size")):
            stats.inc("total")
            stats.inc("skipped")
            item = DownloadItem(cid, fname, c.get("size"), dest, instancia)
            if db:
                db.save_arquivo(item)
            download_queue.put(item)
            continue

        with planned_lock:
            dest = _unique(dest, planned)
            planned.add(dest)

        stats.inc("total")
        item = DownloadItem(cid, fname, c.get("size"), dest, instancia)
        if db:
            db.save_arquivo(item)
        download_queue.put(item)


# =============================================================================
# Estágio 2 — Download worker
# Consome download_queue, baixa o arquivo, empurra para organize_queue.
# =============================================================================

def download_worker(
    token_path:      Path,
    download_queue:  "queue.Queue",
    organize_queue:  "queue.Queue",
    stats:           Stats,
) -> None:
    service = _new_service(token_path)
    while True:
        item = download_queue.get()
        if item is _SENTINEL:
            download_queue.put(_SENTINEL)   # propaga para outros workers
            return
        try:
            if not _skip(item.destination, item.file_size):
                _do_download(service, item.file_id, item.destination)
                stats.inc("downloaded")
            organize_queue.put(item)
        except Exception as exc:
            stats.add_error(f"Download {item.file_name}: {exc}")


def _do_download(service, file_id: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    req = service.files().get_media(fileId=file_id, supportsAllDrives=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with tmp.open("wb") as fh:
        dl = MediaIoBaseDownload(fh, req)
        done = False
        while not done:
            _, done = dl.next_chunk()
    tmp.replace(dest)


# =============================================================================
# Estágio 3 — Organize worker
# Consome organize_queue, extrai autos, consulta SIF, copia para pasta da lei.
# =============================================================================

class SifClient:
    """Rate-limit global; HTTP+parse em paralelo (sem lock no I/O)."""

    def __init__(self, rate: float = 2.0):
        self._session:      "requests.Session | None" = None
        self._sess_lock     = threading.Lock()
        self._cache:        dict[str, str | None] = {}
        self._cache_lock    = threading.Lock()
        self._throttle_lock = threading.Lock()
        self._interval      = 1.0 / max(rate, 0.1)
        self._last          = 0.0

    def _session_(self) -> "requests.Session":
        with self._sess_lock:
            if self._session is None:
                s = requests.Session()
                s.headers["User-Agent"] = "Mozilla/5.0"
                try:
                    s.post(LOGIN_URL, data={"login": LOGIN_USER, "password": LOGIN_PASS,
                                            "Button_DoLogin": "Login"}, timeout=30).raise_for_status()
                except Exception as e:
                    print(f"[SIF] login: {e}", flush=True)
                self._session = s
            return self._session

    def _throttle(self):
        with self._throttle_lock:
            wait = self._interval - (time.monotonic() - self._last)
            if wait > 0:
                time.sleep(wait)
            self._last = time.monotonic()

    def get_lei(self, idn: str, tipo: str) -> str | None:
        key = f"{idn}{tipo}"
        with self._cache_lock:
            if key in self._cache:
                return self._cache[key]
        self._throttle()
        result = self._query(self._session_(), idn, tipo)
        with self._cache_lock:
            self._cache[key] = result
        return result

    def _query(self, s: "requests.Session", idn: str, tipo: str) -> str | None:
        try:
            r = s.get(AUTO_URL, params={"Idn_Doct_Lavr": idn, "Tip_Auto": tipo}, timeout=30)
            r.raise_for_status()
        except Exception:
            return None
        idx = r.content.find(b"%PDF")
        if idx == -1:
            return None
        try:
            with pdfplumber.open(io.BytesIO(r.content[idx:])) as pdf:
                txt = "\n".join(p.extract_text() or "" for p in pdf.pages)
        except Exception:
            return None
        pos = txt.upper().find("DISPOSITIVO LEGAL TRANSGREDIDO")
        if pos == -1:
            return None
        m = LEI_RE.search(txt[pos: pos + 400])
        return re.sub(r"\s+", " ", m.group(0).upper()).strip() if m else None


def organize_worker(
    organize_queue: "queue.Queue",
    sif:            SifClient,
    lei_dir:        Path,
    stats:          Stats,
    db:             "CacheDB | None" = None,
) -> None:
    while True:
        item = organize_queue.get()
        if item is _SENTINEL:
            organize_queue.put(_SENTINEL)
            return
        try:
            _do_organize(item, sif, lei_dir, stats, db)
        except Exception as exc:
            stats.add_error(f"Organize {item.file_name}: {exc}")


_DECISAO_RE = re.compile(r"DISPOSITIVO DA DECIS[AÃ]O", re.IGNORECASE)


def _do_organize(item: DownloadItem, sif: SifClient, lei_dir: Path, stats: Stats,
                 db: "CacheDB | None" = None) -> None:
    try:
        _organizar(item, sif, lei_dir, stats, db)
    finally:
        # Deleta o bruto após processar, independente do resultado
        try:
            item.destination.unlink(missing_ok=True)
        except Exception:
            pass


def _organizar(item: DownloadItem, sif: SifClient, lei_dir: Path, stats: Stats,
               db: "CacheDB | None" = None) -> None:
    # Verifica cache SIF antes de abrir o PDF
    if db:
        found, cached_leis = db.get_sif(item.file_id)
        if found:
            if not cached_leis:
                stats.inc("sem_lei")
            else:
                try:
                    with pdfplumber.open(item.destination) as pdf:
                        txt = "\n".join(p.extract_text() or "" for p in pdf.pages[:3])
                except Exception:
                    txt = ""
                if not _DECISAO_RE.search(txt):
                    stats.inc("sem_lei")
                    return
                for lei in sorted(cached_leis):
                    d = lei_dir / item.instancia / _san_dir(lei)
                    d.mkdir(parents=True, exist_ok=True)
                    dst = d / item.destination.name
                    if not dst.exists():
                        shutil.copy2(item.destination, dst)
                    stats.inc("organized")
                    stats.add_lei(lei, item.instancia)
            return

    try:
        with pdfplumber.open(item.destination) as pdf:
            txt = "\n".join(p.extract_text() or "" for p in pdf.pages[:3])
    except Exception:
        stats.inc("sem_lei")
        if db:
            db.save_sif(item.file_id, [])
        return

    # Descarta imediatamente se não for decisão
    if not _DECISAO_RE.search(txt):
        stats.inc("sem_lei")
        if db:
            db.save_sif(item.file_id, [])
        return

    autos = AUTO_RE.findall(txt)
    if not autos:
        stats.inc("sem_lei")
        if db:
            db.save_sif(item.file_id, [])
        return

    stats.inc("autos_total", len(autos))
    leis: set[str] = set()
    for idn, tipo in autos:
        lei = sif.get_lei(idn, tipo)
        stats.inc("autos_done")
        if lei:
            leis.add(lei)

    if db:
        db.save_sif(item.file_id, sorted(leis))

    if not leis:
        stats.inc("sem_lei")
        return

    for lei in sorted(leis):
        d = lei_dir / item.instancia / _san_dir(lei)
        d.mkdir(parents=True, exist_ok=True)
        dst = d / item.destination.name
        if not dst.exists():
            shutil.copy2(item.destination, dst)
        stats.inc("organized")
        stats.add_lei(lei, item.instancia)


# =============================================================================
# Display
# =============================================================================

def _display(
    stats:          Stats,
    total_folders:  int,
    download_q:     "queue.Queue",
    organize_q:     "queue.Queue",
    stop:           threading.Event,
) -> None:
    while not stop.wait(3):
        s    = stats.snapshot()
        ts   = time.strftime("%H:%M:%S")

        # Progresso real = PDFs totalmente processados (organizados + sem_lei) / total descobertos
        pdfs_done = s["organized"] + s["sem_lei"]
        pct_pdfs  = (pdfs_done / s["total"] * 100) if s["total"] else 0

        # Progresso SIF = autos verificados / autos encontrados
        pct_sif   = (s["autos_done"] / s["autos_total"] * 100) if s["autos_total"] else 0

        lines = [
            "",
            f"---------- [{ts}] ----------",
            f"Pastas indexadas : {s['indexed']:>4} / {total_folders}",
            f"PDFs descobertos : {s['total']}",
            f"Baixados         : {s['downloaded'] + s['skipped']:>6}  ({s['downloaded']} novos + {s['skipped']} já tinham)",
            f"",
            f"Progresso geral  : {pdfs_done:>6} / {s['total']}  ({pct_pdfs:.1f}%)",
            f"Autos verificados: {s['autos_done']:>6} / {s['autos_total']}  ({pct_sif:.1f}%)",
            f"",
            f"Fila download    : {download_q.qsize():>4}  |  Fila organizar: {organize_q.qsize():>4}",
            f"Organizados      : {s['organized']:>6}  |  Sem lei: {s['sem_lei']}  |  Erros: {s['errors']}",
        ]
        if s["lei"]:
            lines.append("")
            for key, cnt in sorted(s["lei"], key=lambda x: -x[1]):
                inst, lei = key.split("/", 1)
                lines.append(f"  {cnt:>5}  {'1ª' if '1a' in inst else '2ª'}  {lei}")
        print("\n".join(lines), flush=True)


# =============================================================================
# Main
# =============================================================================

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Pipeline contínuo: indexa → baixa → organiza por lei.")
    p.add_argument("--output",           default="votos_relatores_pdfs")
    p.add_argument("--lei-output",       default="pdfs_por_lei")
    p.add_argument("--credentials",      default="credentials.json")
    p.add_argument("--token",            default="token.json")
    p.add_argument("--cache",            default="pipeline_cache.db", help="Arquivo SQLite de cache (padrão: pipeline_cache.db)")
    p.add_argument("--instancia",        choices=["1","2","ambas"], default="ambas")
    p.add_argument("--index-workers",    type=int,   default=20,  help="Workers de indexação (padrão: 20)")
    p.add_argument("--download-workers", type=int,   default=10,  help="Workers de download (padrão: 10)")
    p.add_argument("--organize-workers", type=int,   default=8,   help="Workers de organização (padrão: 8)")
    p.add_argument("--sif-rate",         type=float, default=2.0, help="Consultas SIF/s (padrão: 2.0)")
    p.add_argument("--so-download",      action="store_true",     help="Só baixa, sem organizar")
    p.add_argument("--refresh-index",    action="store_true",     help="Ignora cache de índice e reindexe o Drive")
    p.add_argument("--refresh-sif",      action="store_true",     help="Ignora cache SIF e reconsulta todos os autos")
    p.add_argument("--no-cache",         action="store_true",     help="Desativa o cache completamente")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    if not HAS_PDF_DEPS and not args.so_download:
        print("Instale: pip install pdfplumber requests\nOu use --so-download")

    base = Path.cwd()
    R = lambda s: Path(s) if Path(s).is_absolute() else base / s
    output_dir   = R(args.output)
    lei_dir      = R(args.lei_output)
    creds_path   = R(args.credentials)
    token_path   = R(args.token)
    instancias   = ["1","2"] if args.instancia == "ambas" else [args.instancia]

    # Cache SQLite
    db: CacheDB | None = None
    if not args.no_cache:
        db = CacheDB(R(args.cache))
        if args.refresh_index:
            db.clear_arquivos()
            print("Cache de índice limpo.", flush=True)
        if args.refresh_sif:
            db.clear_sif()
            print("Cache SIF limpo.", flush=True)

    # Auth interativa (uma vez, no thread principal)
    print("Autenticando...", flush=True)
    try:
        _load_creds(creds_path, token_path)
    except FileNotFoundError as e:
        print(e, file=sys.stderr); return 2

    # Filas entre estágios
    download_queue: queue.Queue = queue.Queue(maxsize=500)
    organize_queue: queue.Queue = queue.Queue()

    # Estado compartilhado
    stats        = Stats()
    seen_files   = set[str]()
    seen_lock    = threading.Lock()
    planned      = set[Path]()
    planned_lock = threading.Lock()

    use_cache = db and db.count_arquivos() > 0
    if use_cache:
        # Carrega índice do cache — sem chamar a API do Drive
        cached_items = db.load_arquivos()
        total_folders = 0
        print(f"Cache de índice encontrado: {len(cached_items)} arquivos. Pulando indexação.", flush=True)
        print(f"Iniciando pipeline: {args.download_workers} download / {args.organize_workers} organize workers\n", flush=True)

        # Display thread
        stop = threading.Event()
        disp = threading.Thread(
            target=_display,
            args=(stats, 0, download_queue, organize_queue, stop),
            daemon=True,
        )
        disp.start()

        sif = SifClient(rate=args.sif_rate) if HAS_PDF_DEPS and not args.so_download else None

        org_pool = ThreadPoolExecutor(max_workers=args.organize_workers, thread_name_prefix="org")
        org_futs = []
        if sif:
            org_futs = [org_pool.submit(organize_worker, organize_queue, sif, lei_dir, stats, db)
                        for _ in range(args.organize_workers)]

        dl_pool = ThreadPoolExecutor(max_workers=args.download_workers, thread_name_prefix="dl")
        dl_futs = [dl_pool.submit(download_worker, token_path, download_queue, organize_queue, stats)
                   for _ in range(args.download_workers)]

        # Alimenta download_queue com itens do cache
        for item in cached_items:
            with seen_lock:
                seen_files.add(item.file_id)
            stats.inc("total")
            if _skip(item.destination, item.file_size):
                stats.inc("skipped")
            download_queue.put(item)

    else:
        # Indexação normal via API do Drive
        service = _new_service(token_path)
        configs = []
        if "1" in instancias: configs.append(("1a_instancia","sess",is_1a))
        if "2" in instancias: configs.append(("2a_instancia","voto",is_2a))

        all_folders: list[tuple[dict, Path, str]] = []
        for subpasta, hint, match_fn in configs:
            print(f"Buscando pastas {subpasta}...", flush=True)
            folders = [f for f in _iter(
                service,
                f"(trashed=false) and (mimeType='{FOLDER_MIME}') and (name contains '{hint}')",
                "id,name,mimeType,shortcutDetails",
            ) if match_fn(f.get("name",""))]
            print(f"  {len(folders)} pastas encontradas", flush=True)
            inst_dir = output_dir / subpasta
            for f in folders:
                fname = _san(f.get("name", f["id"]))
                all_folders.append((f, inst_dir / f"{fname} - {f['id'][:8]}", subpasta))

        total_folders = len(all_folders)
        print(f"\nTotal de pastas-raiz: {total_folders}", flush=True)
        print(f"Iniciando pipeline: {args.index_workers} index / {args.download_workers} download / {args.organize_workers} organize workers\n", flush=True)

        # Display thread
        stop = threading.Event()
        disp = threading.Thread(
            target=_display,
            args=(stats, total_folders, download_queue, organize_queue, stop),
            daemon=True,
        )
        disp.start()

        sif = SifClient(rate=args.sif_rate) if HAS_PDF_DEPS and not args.so_download else None

        org_pool = ThreadPoolExecutor(max_workers=args.organize_workers, thread_name_prefix="org")
        org_futs = []
        if sif:
            org_futs = [org_pool.submit(organize_worker, organize_queue, sif, lei_dir, stats, db)
                        for _ in range(args.organize_workers)]

        dl_pool = ThreadPoolExecutor(max_workers=args.download_workers, thread_name_prefix="dl")
        dl_futs = [dl_pool.submit(download_worker, token_path, download_queue, organize_queue, stats)
                   for _ in range(args.download_workers)]

        idx_pool = ThreadPoolExecutor(max_workers=args.index_workers, thread_name_prefix="idx")
        idx_futs = {
            idx_pool.submit(
                index_worker, token_path, folder, dest, subpasta,
                download_queue, seen_files, seen_lock, planned, planned_lock, stats, db,
            ): folder
            for folder, dest, subpasta in all_folders
        }

        for fut in as_completed(idx_futs):
            try:
                fut.result()
            except Exception as exc:
                stats.add_error(f"Index: {exc}")
        idx_pool.shutdown(wait=True)

    # Sinaliza fim para download workers
    download_queue.put(_SENTINEL)
    for fut in as_completed(dl_futs):
        try: fut.result()
        except Exception as exc: stats.add_error(f"DL worker: {exc}")
    dl_pool.shutdown(wait=True)

    print("\n[Downloads concluídos — aguardando organização drenar...]\n", flush=True)

    # Sinaliza fim para organize workers
    if sif:
        organize_queue.put(_SENTINEL)
        for fut in as_completed(org_futs):
            try: fut.result()
            except Exception as exc: stats.add_error(f"Org worker: {exc}")
    org_pool.shutdown(wait=True)

    stop.set()
    disp.join(timeout=2)

    s = stats.snapshot()
    print("\n" + "=" * 60)
    print(f"PDFs encontrados : {s['total']}")
    print(f"Baixados (novos) : {s['downloaded']}")
    print(f"Já estavam       : {s['skipped']}")
    print(f"Organizados      : {s['organized']}")
    print(f"Sem lei          : {s['sem_lei']}")
    print(f"Erros            : {s['errors']}")
    if stats.lei_counter:
        print("\nPor lei:")
        for key, cnt in sorted(stats.lei_counter.items(), key=lambda x: -x[1]):
            inst, lei = key.split("/", 1)
            print(f"  {cnt:>6}  {'1ª' if '1a' in inst else '2ª'}  {lei}")
    if stats.errors:
        print("\nErros:")
        for e in stats.errors[:20]: print(f"  - {e}")
        if len(stats.errors) > 20: print(f"  ... e mais {len(stats.errors)-20}")

    return 0 if not stats.errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
