#!/usr/bin/env python3
"""Baixa PDFs de pastas compartilhadas específicas no Google Drive."""

from __future__ import annotations

import argparse
import re
import sys
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaIoBaseDownload


# =============================================================================
# CONFIGURACAO / FINE TUNING
# Ajuste aqui o que define quais pastas casam com cada instancia.
# O resto do codigo (autenticacao, download, etc.) raramente precisa mudar.
# =============================================================================

# --- Constantes da Google Drive API (nao precisam mudar) -----------------------
SCOPES = ["https://www.googleapis.com/auth/drive.readonly"]
FOLDER_MIME = "application/vnd.google-apps.folder"
PDF_MIME = "application/pdf"
SHORTCUT_MIME = "application/vnd.google-apps.shortcut"


# --- Helper de normalizacao (remove acentos e abaixa caixa) --------------------
# Usado pelos filtros das duas instancias logo abaixo.
def normalize_name(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value)
    without_accents = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return re.sub(r"\s+", " ", without_accents.casefold()).strip()


# --- 2a INSTANCIA: nomes-alvo de pasta ----------------------------------------
# Lista de variacoes aceitas como nome de pasta-raiz da 2a instancia.
# Adicione novas grafias aqui se aparecer alguma pasta nao reconhecida.
TARGET_FOLDER_NAMES = {
    "voto dos relatores",
    "votos dos relatores",
    "voto de relatores",
    "votos de relatores",
    "voto relatores",
    "votos relatores",
    "voto dos relatores(as)",
    "votos dos relatores(as)",
    "voto dos relatres",
    "votos dos relatres",
    "voto das relatoras",
    "votos das relatoras",
    "votos relatoras",
}

NORMALIZED_TARGETS = {normalize_name(name) for name in TARGET_FOLDER_NAMES}


def is_target_folder_name(value: str) -> bool:
    """Match de nome de pasta da 2a instancia: exato OU contem voto(s)+relator(a)(s)."""
    normalized = normalize_name(value)
    if normalized in NORMALIZED_TARGETS:
        return True
    has_vote = re.search(r"\bvotos?\b", normalized) is not None
    has_reporter = any(
        term in normalized
        for term in (
            "relator",
            "relatores",
            "relatora",
            "relatoras",
            "relatres",
        )
    )
    return has_vote and has_reporter


# --- Classes das instancias ---------------------------------------------------
# Cada instancia define:
#   - nome / descricao: para CLI e logs
#   - subpasta: onde os PDFs sao salvos dentro de --output
#   - query_hint: termo passado para 'name contains' na Drive API (otimizacao)
#   - matches(): decide se o nome de uma pasta encontrada serve
class Instancia:
    """Base para as instancias processadas pelo script."""

    nome: str = ""
    descricao: str = ""
    subpasta: str = ""
    query_hint: str = ""  # termo usado em 'name contains' na Drive API

    def matches(self, folder_name: str) -> bool:
        raise NotImplementedError


class PrimeiraInstancia(Instancia):
    nome = "1"
    descricao = "1a instancia (Sessao NNN)"
    subpasta = "1a_instancia"
    query_hint = "sess"

    # Casa "Sessao 123", "Sessao-045", "Sessao.007", "Sessao - 200", etc.
    # Exige 3 digitos, de 001 ate 449.
    _pattern = re.compile(r"^sessao[^\d]+(\d{3})\b")
    _numero_min = 1
    _numero_max = 449  # inclusivo

    def matches(self, folder_name: str) -> bool:
        match = self._pattern.match(normalize_name(folder_name))
        if not match:
            return False
        numero = int(match.group(1))
        return self._numero_min <= numero <= self._numero_max


class SegundaInstancia(Instancia):
    nome = "2"
    descricao = "2a instancia (votos dos relatores)"
    subpasta = "2a_instancia"
    query_hint = "voto"

    def matches(self, folder_name: str) -> bool:
        return is_target_folder_name(folder_name)


# =============================================================================
# IMPLEMENTACAO - dificilmente precisa de ajuste
# =============================================================================


@dataclass
class Stats:
    matching_folders: int = 0
    folders_scanned: int = 0
    pdfs_total: int = 0
    pdfs_already_present: int = 0
    pdfs_pending: int = 0
    pdfs_downloaded: int = 0
    pdfs_skipped: int = 0
    duplicate_ids: int = 0
    errors: list[str] = field(default_factory=list)


@dataclass
class DownloadItem:
    file_item: dict
    destination: Path


def sanitize_filename(value: str, fallback: str = "sem_nome") -> str:
    value = unicodedata.normalize("NFC", value).strip()
    value = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", value)
    value = re.sub(r"\s+", " ", value).strip(" .")
    return value or fallback


def escape_query_string(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "\\'")


def build_query(*parts: str) -> str:
    return " and ".join(f"({part})" for part in parts if part)


def iter_files(service, query: str, fields: str) -> Iterable[dict]:
    page_token = None
    while True:
        response = (
            service.files()
            .list(
                q=query,
                spaces="drive",
                fields=f"nextPageToken, files({fields})",
                pageSize=1000,
                pageToken=page_token,
                supportsAllDrives=True,
                includeItemsFromAllDrives=True,
            )
            .execute()
        )
        yield from response.get("files", [])
        page_token = response.get("nextPageToken")
        if not page_token:
            break


def authenticate(credentials_path: Path, token_path: Path):
    if not credentials_path.exists():
        raise FileNotFoundError(
            f"Arquivo {credentials_path} nao encontrado. "
            "Coloque o JSON OAuth baixado do Google Cloud nesta pasta com o nome credentials.json."
        )

    creds = None
    if token_path.exists():
        creds = Credentials.from_authorized_user_file(str(token_path), SCOPES)

    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            flow = InstalledAppFlow.from_client_secrets_file(str(credentials_path), SCOPES)
            creds = flow.run_local_server(port=0)
        token_path.write_text(creds.to_json(), encoding="utf-8")

    return build("drive", "v3", credentials=creds)


def resolve_shortcut(item: dict) -> dict:
    details = item.get("shortcutDetails") or {}
    target_id = details.get("targetId")
    target_mime = details.get("targetMimeType")
    if not target_id or not target_mime:
        return item

    resolved = dict(item)
    resolved["id"] = target_id
    resolved["mimeType"] = target_mime
    resolved["name"] = item.get("name") or target_id
    return resolved


def find_matching_shared_folders(service, instancia: Instancia) -> list[dict]:
    query = build_query(
        "trashed = false",
        f"mimeType = '{FOLDER_MIME}'",
        f"name contains '{escape_query_string(instancia.query_hint)}'",
    )
    fields = "id, name, mimeType, parents, shortcutDetails"
    matches = []
    for folder in iter_files(service, query, fields):
        if instancia.matches(folder.get("name", "")):
            matches.append(folder)
    return matches


def list_folder_children(service, folder_id: str) -> list[dict]:
    query = build_query(
        f"'{escape_query_string(folder_id)}' in parents",
        "trashed = false",
    )
    fields = "id, name, mimeType, size, shortcutDetails"
    return list(iter_files(service, query, fields))


def unique_path(path: Path) -> Path:
    if not path.exists():
        return path
    stem = path.stem
    suffix = path.suffix
    for index in range(1, 10_000):
        candidate = path.with_name(f"{stem} ({index}){suffix}")
        if not candidate.exists():
            return candidate
    raise RuntimeError(f"Nao foi possivel criar nome unico para {path}")


def unique_planned_path(path: Path, planned_paths: set[Path]) -> Path:
    if not path.exists() and path not in planned_paths:
        return path
    stem = path.stem
    suffix = path.suffix
    for index in range(1, 10_000):
        candidate = path.with_name(f"{stem} ({index}){suffix}")
        if not candidate.exists() and candidate not in planned_paths:
            return candidate
    raise RuntimeError(f"Nao foi possivel criar nome unico para {path}")


def should_skip_existing(path: Path, drive_size: str | None) -> bool:
    if not path.exists() or not drive_size:
        return False
    try:
        return path.stat().st_size == int(drive_size)
    except (OSError, ValueError):
        return False


def download_pdf(service, file_item: dict, destination: Path, stats: Stats) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    request = service.files().get_media(fileId=file_item["id"], supportsAllDrives=True)
    tmp_destination = destination.with_suffix(destination.suffix + ".part")

    with tmp_destination.open("wb") as fh:
        downloader = MediaIoBaseDownload(fh, request)
        done = False
        while not done:
            _, done = downloader.next_chunk()

    tmp_destination.replace(destination)
    stats.pdfs_downloaded += 1
    print(f"  OK: {destination}", flush=True)


def collect_pdfs(
    service,
    folder_id: str,
    local_dir: Path,
    stats: Stats,
    seen_file_ids: set[str],
    seen_folder_ids: set[str],
    planned_paths: set[Path],
    downloads: list[DownloadItem],
) -> None:
    if folder_id in seen_folder_ids:
        return
    seen_folder_ids.add(folder_id)
    stats.folders_scanned += 1

    try:
        children = list_folder_children(service, folder_id)
    except HttpError as exc:
        stats.errors.append(f"Erro ao listar pasta {folder_id}: {exc}")
        return

    for raw_child in children:
        child = resolve_shortcut(raw_child)
        child_id = child.get("id")
        child_name = sanitize_filename(child.get("name", child_id or "sem_nome"))
        child_mime = child.get("mimeType")

        if not child_id:
            stats.errors.append(f"Item sem ID ignorado em {local_dir}: {raw_child!r}")
            continue

        if child_mime == FOLDER_MIME:
            collect_pdfs(
                service,
                child_id,
                local_dir / child_name,
                stats,
                seen_file_ids,
                seen_folder_ids,
                planned_paths,
                downloads,
            )
            continue

        if child_mime != PDF_MIME:
            continue

        if child_id in seen_file_ids:
            stats.duplicate_ids += 1
            stats.pdfs_skipped += 1
            continue

        seen_file_ids.add(child_id)
        stats.pdfs_total += 1
        filename = child_name if child_name.casefold().endswith(".pdf") else f"{child_name}.pdf"
        destination = local_dir / filename
        if should_skip_existing(destination, child.get("size")):
            stats.pdfs_already_present += 1
            stats.pdfs_skipped += 1
            continue

        destination = unique_planned_path(destination, planned_paths)
        planned_paths.add(destination)
        downloads.append(DownloadItem(file_item=child, destination=destination))


def progress_bar(current: int, total: int, width: int = 24) -> str:
    if total <= 0:
        return "-" * width
    filled = round(width * current / total)
    return "#" * filled + "." * (width - filled)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Baixa PDFs de pastas compartilhadas especificas no Google Drive."
    )
    parser.add_argument(
        "--output",
        default="votos_relatores_pdfs",
        help="Pasta local de destino. Padrao: votos_relatores_pdfs",
    )
    parser.add_argument(
        "--credentials",
        default="credentials.json",
        help="Caminho do JSON OAuth. Padrao: credentials.json",
    )
    parser.add_argument(
        "--token",
        default="token.json",
        help="Caminho do token OAuth local. Padrao: token.json",
    )
    parser.add_argument(
        "--instancia",
        choices=["1", "2", "ambas"],
        default="ambas",
        help="Quais instancias baixar: 1 (1a), 2 (2a) ou ambas. Padrao: ambas",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    base_dir = Path.cwd()
    output_dir = Path(args.output).expanduser()
    credentials_path = Path(args.credentials).expanduser()
    token_path = Path(args.token).expanduser()

    if not output_dir.is_absolute():
        output_dir = base_dir / output_dir
    if not credentials_path.is_absolute():
        credentials_path = base_dir / credentials_path
    if not token_path.is_absolute():
        token_path = base_dir / token_path

    selected: list[Instancia] = []
    if args.instancia in ("1", "ambas"):
        selected.append(PrimeiraInstancia())
    if args.instancia in ("2", "ambas"):
        selected.append(SegundaInstancia())

    stats = Stats()
    seen_file_ids: set[str] = set()
    seen_folder_ids: set[str] = set()
    planned_paths: set[Path] = set()
    downloads: list[DownloadItem] = []

    try:
        service = authenticate(credentials_path, token_path)
    except FileNotFoundError as exc:
        print(exc, file=sys.stderr)
        return 2
    except HttpError as exc:
        print(f"Erro ao acessar Google Drive: {exc}", file=sys.stderr)
        return 1

    for instancia in selected:
        print(f"\n=== {instancia.descricao} ===", flush=True)
        try:
            folders = find_matching_shared_folders(service, instancia)
        except HttpError as exc:
            msg = f"Erro ao buscar pastas da {instancia.descricao}: {exc}"
            print(msg, file=sys.stderr)
            stats.errors.append(msg)
            continue

        stats.matching_folders += len(folders)
        print(f"Pastas encontradas: {len(folders)}", flush=True)
        if not folders:
            continue

        instancia_output = output_dir / instancia.subpasta
        print(f"\nIndexando PDFs de {instancia.descricao}...", flush=True)
        for index, folder in enumerate(folders, start=1):
            folder_name = sanitize_filename(folder.get("name", folder["id"]))
            folder_destination = instancia_output / f"{folder_name} - {folder['id'][:8]}"
            print(
                f"[{index}/{len(folders)}] Indexando pasta: {folder.get('name', folder['id'])}",
                flush=True,
            )
            collect_pdfs(
                service,
                folder["id"],
                folder_destination,
                stats,
                seen_file_ids,
                seen_folder_ids,
                planned_paths,
                downloads,
            )

    stats.pdfs_pending = len(downloads)

    print("\nInventario inicial")
    print(f"Pastas encontradas: {stats.matching_folders}", flush=True)
    print(f"Pastas/subpastas examinadas: {stats.folders_scanned}", flush=True)
    print(f"Votos/PDFs unicos encontrados: {stats.pdfs_total}", flush=True)
    print(f"Ja baixados: {stats.pdfs_already_present}", flush=True)
    print(f"Faltando baixar: {stats.pdfs_pending}", flush=True)
    print(f"Duplicados ignorados por ID: {stats.duplicate_ids}", flush=True)
    print(f"Erros durante o inventario: {len(stats.errors)}", flush=True)

    if downloads:
        print("\nIniciando downloads...", flush=True)

    for index, item in enumerate(downloads, start=1):
        percent = (index / len(downloads)) * 100
        bar = progress_bar(index, len(downloads))
        print(
            f"[{index}/{len(downloads)}] [{bar}] {percent:5.1f}% "
            f"Baixando: {item.destination.name}",
            flush=True,
        )
        try:
            download_pdf(service, item.file_item, item.destination, stats)
        except HttpError as exc:
            stats.errors.append(
                f"Erro ao baixar {item.destination.name} ({item.file_item['id']}): {exc}"
            )
        except OSError as exc:
            stats.errors.append(
                f"Erro local ao salvar {item.destination.name} ({item.file_item['id']}): {exc}"
            )

    print("\nResumo")
    print(f"Pastas encontradas: {stats.matching_folders}")
    print(f"Pastas/subpastas examinadas: {stats.folders_scanned}")
    print(f"Votos/PDFs unicos encontrados: {stats.pdfs_total}")
    print(f"Ja estavam baixados: {stats.pdfs_already_present}")
    print(f"Faltavam baixar: {stats.pdfs_pending}")
    print(f"PDFs baixados: {stats.pdfs_downloaded}")
    print(f"PDFs pulados: {stats.pdfs_skipped}")
    print(f"Duplicados por ID: {stats.duplicate_ids}")
    print(f"Erros: {len(stats.errors)}")

    if stats.errors:
        print("\nErros encontrados:")
        for error in stats.errors:
            print(f"- {error}")

    return 0 if not stats.errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
