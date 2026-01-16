#!/usr/bin/env python3

import json
import sys
import os
import re
import time
import threading
import traceback
from datetime import datetime, timedelta
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from typing import Optional, List, Dict, NamedTuple
from enum import Enum
import requests


# ============================================================================
# Configuration (Hard-coded values)
# ============================================================================
TARGET_STATUS = "Retry"  # Process items with empty status or "Retry"
NEW_STATUS = "In Queue"  # Status to set after downloading
DAYS_TO_PROCESS = 1  # Process items from today and yesterday (past 2 days)
STATUS_COLUMN_TITLE = "Status"
EMAIL_COLUMN_TITLE = "Email"
MONDAY_API_URL = "https://api.monday.com/v2"

# Runtime configuration (set by download_attachments function)
_config = {
    "MONDAY_API_TOKEN": "",
    "MONDAY_API_URL": MONDAY_API_URL,
    "STATUS_COLUMN_TITLE": STATUS_COLUMN_TITLE,
    "EMAIL_COLUMN_TITLE": EMAIL_COLUMN_TITLE,
    "DAYS_TO_PROCESS": DAYS_TO_PROCESS,
    "TARGET_STATUS": TARGET_STATUS,
    "NEW_STATUS": NEW_STATUS,
    "BASE_DOWNLOAD_DIR": ""
}


# ============================================================================
# Helper Classes
# ============================================================================
class GroupResult:
    def __init__(self, success: int, failed: int, processed: bool):
        self.success = success
        self.failed = failed
        self.processed = processed
    
    @staticmethod
    def processed(success: int, failed: int) -> 'GroupResult':
        return GroupResult(success, failed, True)
    
    @staticmethod
    def not_processed() -> 'GroupResult':
        return GroupResult(0, 0, False)
    
    @staticmethod
    def failed_group() -> 'GroupResult':
        return GroupResult(0, 1, True)


class ItemResult(Enum):
    SUCCESS = (1, 0)
    FAILURE = (0, 1)
    
    def __init__(self, success: int, failed: int):
        self.success = success
        self.failed = failed


class ItemInfo(NamedTuple):
    """Container for item information"""
    item_id: int
    email: str
    group_name: str


# ============================================================================
# HTTP Client Functions
# ============================================================================
def http_post(json_body: str) -> str:
    """Make a POST request to Monday.com API"""
    headers = {
        "Authorization": _config["MONDAY_API_TOKEN"],
        "Content-Type": "application/json"
    }
    
    response = requests.post(
        _config["MONDAY_API_URL"],
        headers=headers,
        data=json_body
    )
    
    if not response.ok:
        error_body = response.text if response.text else "No error body"
        raise IOError(f"HTTP error {response.status_code}: {error_body}")
    
    return response.text


def http_download_file(url: str) -> bytes:
    """Download file from public URL (no auth required)"""
    response = requests.get(url)
    
    if not response.ok:
        raise IOError(f"Download failed: {response.status_code} for URL: {url}")
    
    return response.content


def http_download_file_with_auth(url: str) -> bytes:
    """Download file from Monday.com API (auth required)"""
    headers = {
        "Authorization": _config["MONDAY_API_TOKEN"]
    }
    
    response = requests.get(url, headers=headers)
    
    if not response.ok:
        error_body = response.text if response.text else "No error body"
        raise IOError(f"Download failed: {response.status_code} for URL: {url}. Error: {error_body}")
    
    return response.content


# ============================================================================
# File Downloader Functions
# ============================================================================
def save_file(file_name: str, data: bytes, download_dir: Optional[str] = None) -> None:
    """Save file to specified directory"""
    if download_dir is None:
        download_dir = _config["BASE_DOWNLOAD_DIR"]
    
    if file_name is None or not file_name.strip():
        file_name = f"attachment_{int(time.time() * 1000)}"
    
    dir_path = Path(download_dir)
    dir_path.mkdir(parents=True, exist_ok=True)
    
    # Handle duplicate filenames
    output_path = dir_path / file_name
    counter = 1
    base_name = file_name
    extension = ""
    
    last_dot = file_name.rfind('.')
    if last_dot > 0:
        base_name = file_name[:last_dot]
        extension = file_name[last_dot:]
    
    while output_path.exists():
        new_name = f"{base_name}_{counter}{extension}"
        output_path = dir_path / new_name
        counter += 1
    
    output_path.write_bytes(data)
    print(f"   Saved: {output_path.absolute()}", file=sys.stderr)


# ============================================================================
# Item Service Functions
# ============================================================================
_status_column_id: Optional[str] = None
_email_column_id: Optional[str] = None
_group_id_cache: Dict[str, str] = {}


def get_status_column_id(board_id: int) -> str:
    """Get the status column ID from the board structure"""
    global _status_column_id
    if _status_column_id is not None:
        return _status_column_id
    
    payload = (
        "{ \"query\": \"query { "
        f"boards(ids:{board_id}) {{ "
        "columns { id title type } "
        "} }\" }"
    )
    
    response = http_post(payload)
    root = json.loads(response)
    
    if "errors" in root:
        print(f"ERROR: GraphQL errors while fetching columns:", file=sys.stderr)
        print(root["errors"], file=sys.stderr)
        raise RuntimeError(f"Failed to fetch columns: {root['errors']}")
    
    boards_node = root.get("data", {}).get("boards", [])
    if not boards_node:
        raise RuntimeError(f"Board not found: {board_id}")
    
    columns = boards_node[0].get("columns", [])
    
    for col in columns:
        title = col.get("title", "")
        if _config["STATUS_COLUMN_TITLE"].lower() == title.lower():
            _status_column_id = col.get("id", "")
            print(f"Found Status column ID: {_status_column_id}", file=sys.stderr)
            return _status_column_id
    
    # Fallback: try to find by ID
    for col in columns:
        col_id = col.get("id", "")
        if col_id.lower() == "status" or "status" in col_id.lower():
            _status_column_id = col_id
            print(f"Found Status column by ID: {_status_column_id}", file=sys.stderr)
            return _status_column_id
    
    raise RuntimeError(f"Status column not found in board {board_id}")


def get_email_column_id(board_id: int) -> Optional[str]:
    """Get the email column ID from the board structure"""
    global _email_column_id
    if _email_column_id is not None:
        return _email_column_id
    
    payload = (
        "{ \"query\": \"query { "
        f"boards(ids:{board_id}) {{ "
        "columns { id title type } "
        "} }\" }"
    )
    
    response = http_post(payload)
    root = json.loads(response)
    
    if "errors" in root:
        print(f"WARNING: GraphQL errors while fetching columns for email:", file=sys.stderr)
        print(root["errors"], file=sys.stderr)
        return None
    
    boards_node = root.get("data", {}).get("boards", [])
    if not boards_node:
        return None
    
    columns = boards_node[0].get("columns", [])
    
    for col in columns:
        title = col.get("title", "")
        if _config["EMAIL_COLUMN_TITLE"].lower() == title.lower():
            _email_column_id = col.get("id", "")
            print(f"Found Email column ID: {_email_column_id}", file=sys.stderr)
            return _email_column_id
    
    # Fallback: try to find by ID
    for col in columns:
        col_id = col.get("id", "")
        if col_id.lower() == "email" or "email" in col_id.lower():
            _email_column_id = col_id
            print(f"Found Email column by ID: {_email_column_id}", file=sys.stderr)
            return _email_column_id
    
    print(f"WARNING: Email column not found in board {board_id}", file=sys.stderr)
    return None


def initialize_group_cache(board_id: int) -> None:
    """Initialize group ID cache - fetch all groups once"""
    global _group_id_cache
    if _group_id_cache:
        return
    
    print("Initializing group ID cache...", file=sys.stderr)
    payload = (
        "{ \"query\": \"query { "
        f"boards(ids:{board_id}) {{ "
        "groups { id title } "
        "} }\" }"
    )
    
    response = http_post(payload)
    root = json.loads(response)
    
    if "errors" in root:
        print(f"ERROR: Failed to fetch groups: {root['errors']}", file=sys.stderr)
        return
    
    boards_node = root.get("data", {}).get("boards", [])
    if not boards_node:
        return
    
    groups = boards_node[0].get("groups", [])
    if not isinstance(groups, list):
        return
    
    for group in groups:
        current_title = group.get("title", "").strip()
        group_id = group.get("id", "")
        
        _group_id_cache[current_title] = group_id
        if current_title.startswith("> "):
            _group_id_cache[current_title[2:].strip()] = group_id
    
    print(f"Cached {len(_group_id_cache)} group IDs", file=sys.stderr)


def _get_group_id_by_title(board_id: int, group_title: str) -> Optional[str]:
    """Get group ID by group title (uses cache if available)"""
    cached_id = _group_id_cache.get(group_title)
    if cached_id is not None:
        return cached_id
    
    for key, value in _group_id_cache.items():
        if _matches_group_title(group_title, key):
            return value
    
    if not _group_id_cache:
        initialize_group_cache(board_id)
        return _get_group_id_by_title(board_id, group_title)
    
    return None


def _matches_group_title(target: str, current: str) -> bool:
    """Check if two group titles match (flexible matching)"""
    if target == current:
        return True
    
    if current.startswith("> "):
        current = current[2:].strip()
        if target == current:
            return True
    
    return _matches_group_flexible(target, current)


def _matches_group_flexible(target_group: str, current_group: str) -> bool:
    """Flexible group matching using keywords"""
    if "NPOP" in target_group and "NPOP" in current_group:
        target_has_la3 = "LA3" in target_group
        target_has_la6 = "LA6" in target_group
        current_has_la3 = "LA3" in current_group
        current_has_la6 = "LA6" in current_group
        
        if (target_has_la3 and current_has_la3) or (target_has_la6 and current_has_la6):
            if "SOBEYSMIF" in target_group and "SOBEYSMIF" in current_group:
                return True
            if "MIFLAOPS" in target_group and "MIFLAOPS" in current_group:
                return True
    
    if "New Tender" in target_group and "New Tender" in current_group:
        regions = ["Atlantic", "West", "Quebec", "Ontario"]
        for region in regions:
            if region in target_group and region in current_group:
                return True
    
    if ("Pepsi" in target_group and "Pepsi" in current_group and
        "Load Tender" in target_group and "Load Tender" in current_group):
        return True
    
    return False


def _get_items_from_group_id_optimized_with_date(board_id: int, group_id: str, group_title: str,
                                                  status_col_id: Optional[str],
                                                  target_status: Optional[str],
                                                  email_col_id: Optional[str],
                                                  date_threshold: datetime) -> List[ItemInfo]:
    """OPTIMIZED: Get items from a group with date filtering (last 2 days)"""
    result = []
    cursor = None
    consecutive_empty_pages = 0
    items_checked = 0
    max_items_to_check = 1000
    
    print(f"    Searching for items in group '{group_title}' from last 2 days...", file=sys.stderr)
    
    while items_checked < max_items_to_check:
        cursor_part = f", cursor: \\\"{cursor}\\\"" if cursor else ""
        page_limit = 100
        
        column_values_part = "column_values { id text } " if (status_col_id or email_col_id) else ""
        
        payload = (
            "{ \"query\": \"query { "
            f"boards(ids:{board_id}) {{ "
            f"items_page(limit: {page_limit}{cursor_part}) {{ "
            "cursor "
            "items { "
            "id "
            "created_at "
            "group { id title } "
            f"{column_values_part}"
            "} } } }\" }"
        )
        
        response = http_post(payload)
        root = json.loads(response)
        
        if "errors" in root:
            return _get_items_from_group_by_search_with_date(
                board_id, group_title, status_col_id, target_status, 
                email_col_id, date_threshold
            )
        
        boards_node = root.get("data", {}).get("boards", [])
        if not boards_node:
            break
        
        items_page = boards_node[0].get("items_page", {})
        items_node = items_page.get("items", [])
        items_checked += len(items_node) if items_node else 0
        
        if not items_node:
            consecutive_empty_pages += 1
            if consecutive_empty_pages >= 2:
                break
        else:
            consecutive_empty_pages = 0
        
        oldest_date_in_page = None
        
        for item in items_node:
            group_node = item.get("group")
            if not group_node:
                continue
            
            item_group_id = group_node.get("id", "")
            if group_id != item_group_id:
                continue
            
            created_at_str = item.get("created_at", "")
            if created_at_str:
                try:
                    created_at = datetime.fromisoformat(created_at_str.replace('Z', '+00:00'))
                    created_at = created_at.replace(tzinfo=None)
                    
                    if oldest_date_in_page is None or created_at < oldest_date_in_page:
                        oldest_date_in_page = created_at
                    
                    if created_at < date_threshold:
                        continue
                except Exception:
                    continue
            else:
                continue
            
            columns_node = item.get("column_values", [])
            email = ""
            current_status = ""
            
            if columns_node:
                for col in columns_node:
                    col_id = col.get("id", "")
                    if status_col_id and status_col_id == col_id:
                        current_status = col.get("text", "").strip()
                    elif email_col_id and email_col_id == col_id:
                        email = col.get("text", "").strip()
            
            if status_col_id:
                if not current_status or (target_status and target_status.lower() == current_status.lower()):
                    result.append(ItemInfo(
                        item_id=int(item.get("id", 0)),
                        email=email,
                        group_name=group_title
                    ))
            else:
                result.append(ItemInfo(
                    item_id=int(item.get("id", 0)),
                    email=email,
                    group_name=group_title
                ))
        
        if oldest_date_in_page and oldest_date_in_page < date_threshold and result:
            break
        
        cursor_node = items_page.get("cursor")
        cursor = cursor_node if cursor_node else None
        
        if not cursor:
            break
    
    return result


def _get_items_from_group_by_search_with_date(board_id: int, group_title: str,
                                              status_col_id: Optional[str],
                                              target_status: Optional[str],
                                              email_col_id: Optional[str],
                                              date_threshold: datetime) -> List[ItemInfo]:
    """Get items from a group by searching through all items with date filtering"""
    result = []
    cursor = None
    items_checked = 0
    max_items_to_check = 2000
    
    print(f"    Searching for items in group '{group_title}' from last 2 days...", file=sys.stderr)
    
    while (cursor is not None or items_checked == 0) and items_checked < max_items_to_check:
        cursor_part = f", cursor: \\\"{cursor}\\\"" if cursor else ""
        column_values_part = "column_values { id text } " if (status_col_id or email_col_id) else ""
        
        payload = (
            "{ \"query\": \"query { "
            f"boards(ids:{board_id}) {{ "
            f"items_page(limit: 100{cursor_part}) {{ "
            "cursor "
            "items { "
            "id "
            "created_at "
            "name "
            "group { id title } "
            f"{column_values_part}"
            "} } } }\" }"
        )
        
        response = http_post(payload)
        root = json.loads(response)
        
        if "errors" in root:
            print("ERROR: GraphQL errors:", file=sys.stderr)
            print(root["errors"], file=sys.stderr)
            return []
        
        boards_node = root.get("data", {}).get("boards", [])
        if not boards_node:
            break
        
        items_page = boards_node[0].get("items_page", {})
        items_node = items_page.get("items", [])
        items_checked += len(items_node) if items_node else 0
        
        if not isinstance(items_node, list):
            break
        
        for item in items_node:
            created_at_str = item.get("created_at", "")
            if created_at_str:
                try:
                    created_at = datetime.fromisoformat(created_at_str.replace('Z', '+00:00'))
                    created_at = created_at.replace(tzinfo=None)
                    if created_at < date_threshold:
                        continue
                except Exception:
                    continue
            
            group_node = item.get("group")
            if not group_node:
                continue
            
            current_group_title = group_node.get("title", "").strip()
            
            if current_group_title.startswith("> "):
                current_group_title = current_group_title[2:].strip()
            
            group_matches = False
            if current_group_title == group_title:
                group_matches = True
            else:
                normalized_current = re.sub(r'\([^)]*\)', '', current_group_title).strip()
                normalized_target = re.sub(r'\([^)]*\)', '', group_title).strip()
                
                if normalized_current.lower() == normalized_target.lower():
                    group_matches = True
                elif _matches_group_flexible(group_title, current_group_title):
                    group_matches = True
            
            if not group_matches:
                continue
            
            columns_node = item.get("column_values", [])
            email = ""
            current_status = ""
            
            if columns_node:
                for col in columns_node:
                    col_id = col.get("id", "")
                    if status_col_id and status_col_id == col_id:
                        current_status = col.get("text", "").strip()
                    elif email_col_id and email_col_id == col_id:
                        email = col.get("text", "").strip()
            
            if status_col_id:
                if not current_status or (target_status and target_status.lower() == current_status.lower()):
                    result.append(ItemInfo(
                        item_id=int(item.get("id", 0)),
                        email=email,
                        group_name=group_title
                    ))
            else:
                result.append(ItemInfo(
                    item_id=int(item.get("id", 0)),
                    email=email,
                    group_name=group_title
                ))
        
        cursor_node = items_page.get("cursor")
        cursor = cursor_node if cursor_node else None
        
        if not cursor:
            break
    
    if not result:
        print(f"   WARNING: Searched {items_checked} items but didn't find matching items in group: {group_title}", file=sys.stderr)
    else:
        print(f"   Found {len(result)} matching item(s) in group: {group_title}", file=sys.stderr)
    return result


def get_items_from_group(board_id: int, group_title: str, 
                         status_col_id: Optional[str] = None, 
                         target_status: Optional[str] = None,
                         email_col_id: Optional[str] = None) -> List[ItemInfo]:
    """Get items from a specific group with status and date filtering"""
    days_to_process = _config["DAYS_TO_PROCESS"]
    today = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    date_threshold = today - timedelta(days=days_to_process)
    
    group_id = _get_group_id_by_title(board_id, group_title)
    if group_id is not None:
        return _get_items_from_group_id_optimized_with_date(
            board_id, group_id, group_title, status_col_id, target_status, 
            email_col_id, date_threshold
        )
    
    return _get_items_from_group_by_search_with_date(
        board_id, group_title, status_col_id, target_status, 
        email_col_id, date_threshold
    )


def update_status(item_id: int, new_status: str, board_id: int) -> None:
    """Update Status column"""
    status_col_id = get_status_column_id(board_id)
    
    payload = (
        "{ \"query\": \"mutation { "
        "change_simple_column_value( "
        f"board_id: {board_id}, "
        f"item_id: {item_id}, "
        f"column_id: \\\"{status_col_id}\\\", "
        f"value: \\\"{new_status}\\\" "
        ") { id } "
        "}\" }"
    )
    
    response = http_post(payload)
    root = json.loads(response)
    
    if "errors" in root:
        print(f"ERROR: Failed to update status for item {item_id}", file=sys.stderr)
        print(f"Errors: {root['errors']}", file=sys.stderr)
        raise RuntimeError(f"Status update failed: {root['errors']}")
    
    print(f"Status updated to '{new_status}' for item {item_id}", file=sys.stderr)


# ============================================================================
# Attachment Service Functions
# ============================================================================
def _sanitize_file_name(file_name: str) -> str:
    """Sanitize filename to remove invalid characters"""
    if not file_name:
        return f"attachment_{int(time.time() * 1000)}"
    return re.sub(r'[<>:"|?*\\/]', '_', file_name).strip()


def download_attachments_for_item(item_id: int, download_dir: Optional[str] = None, 
                                   email: str = "", group_name: str = "") -> bool:
    """Downloads all attachments for an item to specified directory"""
    if download_dir is None:
        download_dir = _config["BASE_DOWNLOAD_DIR"]
    
    downloaded = False
    
    payload = (
        "{ \"query\": \"query { "
        f"items(ids: [{item_id}]) {{ "
        "id "
        "updates(limit: 100) { "
        "id "
        "body "
        "assets { "
        "id "
        "name "
        "public_url "
        "file_extension "
        "} "
        "} "
        "} }\" }"
    )
    
    response = http_post(payload)
    root = json.loads(response)
    
    if "errors" in root:
        print("ERROR: GraphQL errors while fetching attachments:", file=sys.stderr)
        print(root["errors"], file=sys.stderr)
        raise RuntimeError(f"Failed to fetch attachments: {root['errors']}")
    
    items_node = root.get("data", {}).get("items", [])
    if not items_node:
        print(f"ERROR: No items returned for item ID: {item_id}", file=sys.stderr)
        return False
    
    item = items_node[0]
    updates = item.get("updates", [])
    
    if not isinstance(updates, list):
        print(f"INFO: No updates found for item {item_id}", file=sys.stderr)
        return False
    
    asset_count = 0
    for update in updates:
        assets = update.get("assets", [])
        if not isinstance(assets, list):
            continue
        
        for asset in assets:
            asset_id = asset.get("id", "")
            file_name = asset.get("name", "")
            file_url = asset.get("public_url", "")
            file_extension = asset.get("file_extension", "")
            
            if not asset_id:
                print("WARNING: Skipping asset with no ID", file=sys.stderr)
                continue
            
            try:
                data = None
                
                if file_url and file_url != "null":
                    try:
                        print(f"   Trying to download from URL: {file_url}", file=sys.stderr)
                        data = http_download_file(file_url)
                    except Exception:
                        print("   URL download failed, trying API endpoint...", file=sys.stderr)
                
                if data is None:
                    download_url = f"https://api.monday.com/v2/file?assetId={asset_id}"
                    print(f"   Downloading from API: {download_url}", file=sys.stderr)
                    data = http_download_file_with_auth(download_url)
                
                if "." not in file_name and file_extension:
                    file_name = f"{file_name}.{file_extension}"
                
                base_name = _sanitize_file_name(file_name)
                if "." in base_name:
                    base_name, ext = base_name.rsplit(".", 1)
                    ext = f".{ext}"
                else:
                    ext = ""
                
                safe_email = _sanitize_file_name(email) if email else "noemail"
                safe_group = _sanitize_file_name(group_name) if group_name else "nogroup"
                safe_group = safe_group.replace("/", "_").replace("\\", "_")
                
                file_name = f"{base_name}__{item_id}__{safe_email}__{safe_group}{ext}"
                
                save_file(file_name, data, download_dir)
                downloaded = True
                asset_count += 1
                print(f"Downloaded: {file_name}", file=sys.stderr)
            except Exception as e:
                print(f"ERROR: Failed to download asset {asset_id}: {str(e)}", file=sys.stderr)
                traceback.print_exc(file=sys.stderr)
    
    if asset_count == 0:
        print(f"INFO: No attachments found for item {item_id}", file=sys.stderr)
    else:
        print(f"Downloaded {asset_count} attachment(s) for item {item_id}", file=sys.stderr)
    
    return downloaded


# ============================================================================
# Main Processing Functions
# ============================================================================
GROUP_EXECUTOR = ThreadPoolExecutor(max_workers=7)
ITEM_EXECUTOR = ThreadPoolExecutor(max_workers=10)


def resolve_board_id(api_token: str, workspace_name: str, board_name: str) -> int:
    """Resolve board ID by board name"""
    original_token = _config["MONDAY_API_TOKEN"]
    _config["MONDAY_API_TOKEN"] = api_token
    
    try:
        payload = (
            "{ \"query\": \"query { "
            "workspaces(limit: 100) { "
            "id name "
            "} "
            "}\" }"
        )
        
        try:
            response = http_post(payload)
            root = json.loads(response)
            if "errors" not in root:
                workspaces = root.get("data", {}).get("workspaces", [])
                for workspace in workspaces:
                    if workspace.get("name", "") == workspace_name:
                        break
        except Exception:
            pass
        
        payload = "{ \"query\": \"query { boards(limit: 500) { id name } }\" }"
        response = http_post(payload)
        root = json.loads(response)
        
        if "errors" in root:
            raise RuntimeError(f"Failed to query boards: {root['errors']}")
        
        boards = root.get("data", {}).get("boards", [])
        for board in boards:
            if board.get("name", "") == board_name:
                return int(board.get("id", 0))
        
        raise RuntimeError(f"Board not found: {board_name}")
    finally:
        _config["MONDAY_API_TOKEN"] = original_token


def process_group(board_id: int, group_title: str, status_col_id: str, email_col_id: Optional[str],
                 download_folder: str, api_token: str) -> GroupResult:
    """Process a single group"""
    lock = threading.Lock()
    
    with lock:
        print("==========================================", file=sys.stderr)
        print(f"Processing Group: {group_title}", file=sys.stderr)
        print(f"Download Folder: {download_folder}", file=sys.stderr)
        print(f"Searching for items from last 2 days with status 'Retry' or empty...", file=sys.stderr)
    
    items = []
    try:
        items = get_items_from_group(
            board_id,
            group_title,
            status_col_id,
            _config["TARGET_STATUS"],
            email_col_id
        )
    except Exception as e:
        with lock:
            print(f"ERROR: Failed to fetch items for group {group_title}: {str(e)}", file=sys.stderr)
            traceback.print_exc(file=sys.stderr)
        return GroupResult.failed_group()
    
    if not items:
        with lock:
            print(f"INFO: No items found in group: {group_title}", file=sys.stderr)
        return GroupResult.processed(0, 0)
    
    with lock:
        print(f"Found {len(items)} item(s) in group: {group_title}", file=sys.stderr)
        print("", file=sys.stderr)
    
    item_futures = []
    for item_info in items:
        future = ITEM_EXECUTOR.submit(
            process_item,
            board_id,
            item_info.item_id,
            download_folder,
            item_info.email,
            item_info.group_name,
            api_token
        )
        item_futures.append(future)
    
    for future in item_futures:
        future.result()
    
    success = 0
    failed = 0
    
    for future in item_futures:
        r = future.result()
        success += r.success
        failed += r.failed
    
    with lock:
        print(f"Group summary for '{group_title}': {success} succeeded, {failed} failed", file=sys.stderr)
        print("", file=sys.stderr)
    
    return GroupResult.processed(success, failed)


def process_item(board_id: int, item_id: int, download_folder: str, 
                 email: str, group_name: str, api_token: str) -> ItemResult:
    """Process a single item"""
    lock = threading.Lock()
    
    try:
        with lock:
            print(f"  Processing item ID: {item_id}", file=sys.stderr)
        
        success = download_attachments_for_item(
            item_id, download_folder, email, group_name
        )
        
        update_status(item_id, _config["NEW_STATUS"], board_id)
        
        with lock:
            if success:
                print(f"  Successfully processed item {item_id}", file=sys.stderr)
            else:
                print(f"  WARNING: No attachments found for item {item_id}", file=sys.stderr)
        
        return ItemResult.SUCCESS
    
    except Exception as e:
        with lock:
            print(f"  ERROR: Failed to process item {item_id}: {str(e)}", file=sys.stderr)
        return ItemResult.FAILURE


def download_attachments(api_token: str, workspace_name: str, board_name: str,
                        groups: List[str], group_folder_map: Dict[str, str]) -> dict:
    """Main function to download attachments from Monday.com"""
    try:
        # Set configuration
        _config["MONDAY_API_TOKEN"] = api_token
        _config["MONDAY_API_URL"] = MONDAY_API_URL
        _config["STATUS_COLUMN_TITLE"] = STATUS_COLUMN_TITLE
        _config["EMAIL_COLUMN_TITLE"] = EMAIL_COLUMN_TITLE
        _config["DAYS_TO_PROCESS"] = DAYS_TO_PROCESS
        _config["TARGET_STATUS"] = TARGET_STATUS
        _config["NEW_STATUS"] = NEW_STATUS
        _config["BASE_DOWNLOAD_DIR"] = ""
        
        print("Starting Monday.com attachment download job...", file=sys.stderr)
        print(f"Workspace: {workspace_name}", file=sys.stderr)
        print(f"Board: {board_name}", file=sys.stderr)
        print(f"Processing items from last 2 days with status 'Retry' or empty", file=sys.stderr)
        print("", file=sys.stderr)
        
        board_id = resolve_board_id(api_token, workspace_name, board_name)
        print(f"Found board ID: {board_id}", file=sys.stderr)
        print("", file=sys.stderr)
        
        initialize_group_cache(board_id)
        print("", file=sys.stderr)
        
        status_col_id = get_status_column_id(board_id)
        email_col_id = get_email_column_id(board_id)
        
        print(f"Found Status column ID: {status_col_id}", file=sys.stderr)
        if email_col_id:
            print(f"Found Email column ID: {email_col_id}", file=sys.stderr)
        print("", file=sys.stderr)
        
        group_futures = []
        for group in groups:
            download_folder = group_folder_map.get(group)
            if not download_folder:
                print(f"WARNING: No folder mapping found for group: {group}", file=sys.stderr)
                continue
            
            future = GROUP_EXECUTOR.submit(
                process_group,
                board_id,
                group,
                status_col_id,
                email_col_id,
                download_folder,
                api_token
            )
            group_futures.append(future)
        
        for future in group_futures:
            future.result()
        
        total_success = 0
        total_failed = 0
        groups_processed = 0
        
        for future in group_futures:
            r = future.result()
            total_success += r.success
            total_failed += r.failed
            if r.processed:
                groups_processed += 1
        
        print("==========================================", file=sys.stderr)
        print("Attachment download job completed", file=sys.stderr)
        print(f"   Groups processed: {groups_processed} / {len(groups)}", file=sys.stderr)
        print(f"   Success: {total_success}", file=sys.stderr)
        print(f"   Failed: {total_failed}", file=sys.stderr)
        
        GROUP_EXECUTOR.shutdown(wait=True)
        ITEM_EXECUTOR.shutdown(wait=True)
        
        return {
            "result": {
                "groups_processed": groups_processed,
                "total_groups": len(groups),
                "success": total_success,
                "failed": total_failed,
                "board_id": board_id
            },
            "capability": "download_attachments"
        }
    
    except Exception as e:
        error_msg = f"{str(e)}\n{traceback.format_exc()}"
        print(f"ERROR: {error_msg}", file=sys.stderr)
        return {
            "error": str(e),
            "capability": "download_attachments"
        }


# ============================================================================
# Main Entry Point
# ============================================================================
def main():
    """Main entry point - reads JSON from stdin, outputs JSON to stdout"""
    try:
        input_data = json.load(sys.stdin)
        
        capability = input_data.get("capability")
        args = input_data.get("args", {})
        
        if capability == "download_attachments":
            result = download_attachments(
                api_token=args.get("api_token"),
                workspace_name=args.get("workspace_name"),
                board_name=args.get("board_name"),
                groups=args.get("groups", []),
                group_folder_map=args.get("group_folder_map", {})
            )
            print(json.dumps(result, indent=2))
        else:
            print(json.dumps({
                "error": f"Unknown capability: {capability}",
                "capability": capability
            }, indent=2))
    
    except Exception as e:
        print(json.dumps({
            "error": f"Error: {str(e)}",
            "capability": "unknown"
        }, indent=2))
        sys.exit(1)


if __name__ == "__main__":
    main()
