#!/usr/bin/env python3
"""
Sync Global Environment Variables Script

This script syncs variables from stacks/global.env to each service's .env file
- Updates existing variables to match global values
- Adds missing global variables
- Preserves service-specific variables
- Creates .env file if it doesn't exist
- Syncs the non-stack harness targets on the EXPLICIT_ENV_TARGETS include list
  (e2e-testing/.env's auth block) — they have no compose.yaml, so the service
  heuristic above never selects them (t_fe015eea)
"""

import hashlib
import os
import re
import sys
import tempfile
import shutil
from pathlib import Path
from typing import Dict, List, Tuple, Optional


# `PASS` covers the bare *_PASS names (EDW_PASS, AIRFLOW_PASS, SUPERSET_PASS,
# VERISIM_DB_PASS) that the e2e-testing harness reads: t_002d0cd4 listed
# PASSWORD|PASSWD but not PASS, so those four printed verbatim (t_fe015eea).
SECRETISH = re.compile(r"(SECRET|PASSWORD|PASSWD|PASS|TOKEN|KEY|CREDENTIAL)", re.IGNORECASE)


def shown(name: str, value: str) -> str:
    """How a value is printed: verbatim for ordinary settings, redacted for secrets.

    WHY (t_002d0cd4): this script runs inside every secret rotation and its output
    lands in provisioning logs. It printed the old and the new value of every
    variable it synced, so a SUPERSET_SECRET_KEY rotation wrote the live at-rest
    key - and the one it replaced - into a plain-text log. A length and a digest
    are enough to see that a value changed, and to correlate it with
    scripts/keydiff.py, which is all that line was ever used for.
    """
    if not SECRETISH.search(name):
        return value
    digest = hashlib.sha256(value.encode()).hexdigest()[:12]
    return f"len={len(value)} sha256={digest}"


def parse_env_file(file_path: Path) -> Tuple[Dict[str, str], List[str]]:
    """Parse an .env file and return a dict of variables and their order."""
    vars_dict = {}
    var_order = []
    
    if not file_path.exists():
        return vars_dict, var_order
    
    with open(file_path, 'r', encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            
            # Skip empty lines and comments
            if not line or line.startswith('#'):
                continue
            
            # Parse variable (handle inline comments)
            # Pattern: VAR_NAME=value # comment
            match = re.match(r'^([^#=]+?)=(.*?)(?:\s*#.*)?$', line)
            if match:
                var_name = match.group(1).strip()
                var_value = match.group(2).strip()
                
                # Remove quotes if present
                if var_value.startswith('"') and var_value.endswith('"'):
                    var_value = var_value[1:-1]
                elif var_value.startswith("'") and var_value.endswith("'"):
                    var_value = var_value[1:-1]
                
                vars_dict[var_name] = var_value
                var_order.append(var_name)
    
    return vars_dict, var_order


def parse_existing_env(file_path: Path, global_vars: Dict[str, str]) -> Tuple[Dict[str, str], Dict[str, str], List[str], List[str]]:
    """
    Parse existing .env file and separate global vars, service-specific vars, and header.
    Returns: (existing_vars, existing_comments, service_specific_vars, file_header)
    """
    existing_vars = {}
    existing_comments = {}
    service_specific_vars = []
    file_header = []
    in_header = True
    
    if not file_path.exists():
        return existing_vars, existing_comments, service_specific_vars, file_header
    
    in_global_section = False
    in_service_section = False
    seen_global_marker = False
    seen_service_marker = False
    
    with open(file_path, 'r', encoding='utf-8') as f:
        for line in f:
            original_line = line
            trimmed = line.strip()
            
            # Skip duplicate section markers
            if trimmed == "# Global Variables (from stacks/global.env)":
                if not seen_global_marker:
                    in_header = False
                    in_global_section = True
                    seen_global_marker = True
                continue  # Skip all instances, we'll add it back later
            
            if trimmed == "# Service-Specific Variables":
                if not seen_service_marker:
                    in_global_section = False
                    in_service_section = True
                    seen_service_marker = True
                continue  # Skip all instances, we'll add it back later
            
            # Collect header comments (only before first section marker)
            if in_header and (trimmed.startswith('#') or not trimmed):
                file_header.append(line.rstrip('\n'))
                if trimmed and trimmed.startswith('#'):
                    in_header = True
                continue
            
            # Once we've seen a section marker, we're out of header
            if seen_global_marker:
                in_header = False
            
            # Skip empty lines in body
            if not trimmed:
                continue
            
            # Parse variable
            match = re.match(r'^([^#=]+?)=(.*?)(?:\s*#.*)?$', trimmed)
            if match:
                var_name = match.group(1).strip()
                var_value = match.group(2).strip()
                
                # Remove quotes if present
                if var_value.startswith('"') and var_value.endswith('"'):
                    var_value = var_value[1:-1]
                elif var_value.startswith("'") and var_value.endswith("'"):
                    var_value = var_value[1:-1]
                
                # Check if this is a global variable or service-specific
                in_header = False  # first variable line marks end of header
                if var_name in global_vars:
                    # Only collect global vars if we're in the global section
                    if in_global_section or not seen_global_marker:
                        existing_vars[var_name] = var_value
                        # Preserve comment if present
                        comment_match = re.search(r'#\s*(.+)$', trimmed)
                        if comment_match:
                            existing_comments[var_name] = comment_match.group(1).strip()
                else:
                    # Service-specific variable — collect when not inside global section.
                    # This also handles flat .env files (fill_env output) with no section
                    # markers, where in_global_section is always False.
                    if not in_global_section:
                        service_specific_vars.append(original_line.rstrip('\n'))
            else:
                # Non-variable line (comment, etc.) - only preserve if in service section
                # Skip old/orphaned comments from global section
                if in_service_section or (not in_global_section and not in_header):
                    # Only preserve if it's not an old header comment
                    if not (trimmed.startswith('# =================================') or 
                            trimmed.startswith('# Service:') or
                            trimmed.startswith('# Global variables') or
                            trimmed.startswith('# This file is automatically')):
                        service_specific_vars.append(original_line.rstrip('\n'))
    
    return existing_vars, existing_comments, service_specific_vars, file_header


def is_intentional_override(comment: str) -> bool:
    """Check if a comment indicates an intentional override."""
    if not comment:
        return False
    override_keywords = ['different', 'override', 'service-specific', 'custom', 'note']
    return any(keyword.lower() in comment.lower() for keyword in override_keywords)


def sync_service_env(service_dir: Path, global_vars: Dict[str, str], global_var_order: List[str]) -> Tuple[int, int]:
    """Sync global variables to a service's .env file. Returns (updated_count, added_count)."""
    service_name = service_dir.name
    service_env_path = service_dir / '.env'
    
    print(f"\nProcessing: {service_name}", flush=True)
    
    # Parse existing .env file
    existing_vars, existing_comments, service_specific_vars, file_header = parse_existing_env(
        service_env_path, global_vars
    )
    
    if not service_env_path.exists():
        print("  .env file does not exist, will create it", flush=True)
        # Create default header if file doesn't exist
        file_header = [
            "# ============================================",
            f"# Service: {service_name}",
            "# ============================================",
            "# Global variables (synced from stacks/global.env)",
            "# This file is automatically maintained by global-env-sync.py",
            ""
        ]

    # Build new .env file content
    new_content = []

    # Add header (or preserve existing)
    # Filter out any existing "Global Variables" section markers from header
    filtered_header = []
    for header_line in file_header:
        if header_line.strip() != "# Global Variables (from stacks/global.env)":
            filtered_header.append(header_line)

    if filtered_header:
        new_content.extend(filtered_header)
        # Ensure there's a blank line before the Global Variables section
        if filtered_header and filtered_header[-1].strip():
            new_content.append("")
    else:
        new_content.extend([
            "# ============================================",
            f"# Service: {service_name}",
            "# ============================================",
            "# Global variables (synced from stacks/global.env)",
            "# This file is automatically maintained by global-env-sync.py",
            ""
        ])
    
    # Add global variables section (only once)
    new_content.append("# Global Variables (from stacks/global.env)")
    new_content.append("")
    
    updated_count = 0
    added_count = 0
    
    for var_name in global_var_order:
        var_value = global_vars[var_name]
        comment = ""
        preserve_override = False
        
        # Check if variable existed before
        if var_name in existing_vars:
            old_value = existing_vars[var_name]
            
            # Check if this is a service-specific override
            if old_value != var_value and var_name in existing_comments:
                comment_text = existing_comments[var_name]
                # Check if comment indicates this is intentional
                if is_intentional_override(comment_text):
                    print(f"  Preserved override: {var_name} = {shown(var_name, old_value)} (comment indicates intentional)", flush=True)
                    preserve_override = True
                    var_value = old_value
                    comment = f" # {comment_text}"
                else:
                    print(f"  Updated: {var_name} = {shown(var_name, old_value)} -> {shown(var_name, var_value)}", flush=True)
                    updated_count += 1
                    comment = f" # {comment_text}"
            elif old_value != var_value:
                print(f"  Updated: {var_name} = {shown(var_name, old_value)} -> {shown(var_name, var_value)}", flush=True)
                updated_count += 1
            else:
                print(f"  Unchanged: {var_name}", flush=True)
            
            # Preserve existing comment if available and not already set
            if not preserve_override and var_name in existing_comments and not comment:
                comment = f" # {existing_comments[var_name]}"
        else:
            print(f"  Added: {var_name} = {shown(var_name, var_value)}", flush=True)
            added_count += 1
        
        new_content.append(f"{var_name}={var_value}{comment}")
    
    # Add service-specific variables section if any exist
    # Filter out duplicate section markers and old header content
    filtered_service_vars = []
    for var_line in service_specific_vars:
        trimmed = var_line.strip()
        # Skip duplicate section markers
        if trimmed in ["# Service-Specific Variables", "# Global Variables (from stacks/global.env)"]:
            continue
        # Skip old header patterns that shouldn't be in service-specific section
        if trimmed.startswith("# ====================================") or \
           (trimmed.startswith("# Service:") and "Service:" in trimmed) or \
           (trimmed.startswith("# Global variables") and "synced" in trimmed.lower()) or \
           (trimmed.startswith("# This file is automatically")):
            continue
        filtered_service_vars.append(var_line)
    
    if filtered_service_vars:
        new_content.append("")
        new_content.append("# Service-Specific Variables")
        new_content.append("")
        new_content.extend(filtered_service_vars)
    
    # Write the new .env through the shared 0600 atomic path (t_bec3549f). The
    # helper is shared with the explicit-include harness targets so the mode
    # invariant has ONE implementation, not a second copy that can drift.
    try:
        err = write_env_0600(service_env_path, new_content)
    except Exception as e:
        print(f"  [ERROR] Unexpected error: {e}", flush=True)
        print(f"  Skipping {service_name}", flush=True)
        return 0, 0
    if err:
        print(f"  [ERROR] {err}", flush=True)
        print(f"  Skipping {service_name}", flush=True)
        return 0, 0

    print(f"  [OK] Synced: {updated_count} updated, {added_count} added", flush=True)
    return updated_count, added_count


def write_env_0600(env_path: Path, lines: List[str]) -> str:
    """Write `lines` to `env_path` through a 0600 temp file, atomically.

    Returns "" on success, or a one-line reason on failure.

    The mode is set HERE, before a single byte is written, because this temp file
    becomes the final .env through shutil.move() below.  open(...'w') would create
    it 0666 & ~umask (0644 under the default root umask 0022), and a chmod after
    the move acts on the OLD inode, which is unlinked immediately before the move
    - so a 0600 .env decayed to 0644 on every sync, on every caller (install.sh,
    generate-secrets.sh, a manual run).  These files carry the live credentials,
    so the mode is pinned 0600: os.open's mode argument is still masked by the
    umask, hence the explicit chmod, which also repairs a stale .env.tmp left by
    a crashed run.
    """
    parent = env_path.parent
    # Check if the directory is writable
    if not os.access(parent, os.W_OK):
        return f"Permission denied: Cannot write to {parent}"

    # Create the temp file in the same directory (more reliable on network shares)
    temp_file = env_path.with_suffix('.env.tmp')
    try:
        tmp_fd = os.open(str(temp_file), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        os.chmod(temp_file, 0o600)
        with os.fdopen(tmp_fd, 'w', encoding='utf-8', newline='\n') as f:
            content = '\n'.join(lines)
            if lines:  # Add trailing newline if file has content
                content += '\n'
            f.write(content)
            f.flush()
            os.fsync(f.fileno())  # Force write to disk
    except (PermissionError, OSError) as e:
        if temp_file.exists():
            try:
                temp_file.unlink()
            except OSError:
                pass
        return f"Cannot write temp file: {e}"

    # Replace the original file with the temp file (atomic operation)
    try:
        # Remove read-only attribute if it exists (Windows)
        if env_path.exists():
            try:
                import stat
                current_mode = env_path.stat().st_mode
                os.chmod(env_path, current_mode | stat.S_IWRITE)
            except (OSError, AttributeError, ImportError):
                pass  # Ignore if chmod doesn't work

        # Replace the file using shutil.move (more reliable than replace on network shares)
        if env_path.exists():
            env_path.unlink()  # Remove old file
        shutil.move(str(temp_file), str(env_path))  # Move temp to final location
        # shutil.move is a rename on one filesystem (mode carried) but a copy on
        # a network share, so re-assert the invariant on the final path.
        try:
            os.chmod(env_path, 0o600)
        except OSError:
            pass
    except (PermissionError, OSError) as e:
        if temp_file.exists():
            try:
                temp_file.unlink()
            except OSError:
                pass
        return f"Cannot replace {env_path}: {e}"

    return ""


# ---------------------------------------------------------------------------
# Explicit include list: non-stack directories whose .env must still track
# global.env (t_fe015eea).
#
# WHY this list exists. The service discovery in main() is a compose.yaml
# heuristic, because Docker Compose reads `.env` from the directory that holds
# its compose.yaml and nowhere else. e2e-testing/ is not a stack - it is a test
# harness with a .env.example and NO compose.yaml - so the heuristic never
# selected it: install.sh seeded its .env once from the template, nothing ever
# updated it, and its auth block sat still across every credential rotation.
# Measured 2026-12-12 (t_4c96a817): the block still held 2026-09-21 values
# after the EDW credential rotated on 2026-12-09, and the only repair was a
# hand edit - the thing the env contract forbids. Measured again after the
# 2026-12-13 rebuild (t_868311bf): install.sh re-seeded AIRFLOW_USER /
# SUPERSET_USER to REPLACE_ME and EDW_PASS rotted again.
#
# Adding a directory here is deliberate and per key: the map names each key the
# harness reads and its source. `('global', KEY)` takes global.env's value;
# `('literal', VALUE)` is a stack DECLARATION that no rotation touches (a
# published login NAME, never a credential). Keys NOT listed are the harness's
# own (hosts, ports, the loopback IP, database names) and are left byte-for-byte
# alone; a harness .env never receives a global key it does not read.
#
# The two logins are named `admin` because the stacks declare them:
#   airflow/.env.example        AIRFLOW_WWW_USER_USERNAME=admin
#   airflow/compose.yaml        ${AIRFLOW_WWW_USER_USERNAME:-admin}
#   superset/compose.yaml       SUPERSET_ADMIN_USERNAME: admin
# They are names, not secrets - the PASSWORD keys next to them rotate in
# global.env and are sourced from it.
# ---------------------------------------------------------------------------
EXPLICIT_ENV_TARGETS: Dict[str, Dict[str, Tuple[str, str]]] = {
    'e2e-testing': {
        'EDW_USER':        ('global', 'POSTGRES_USER'),
        'EDW_PASS':        ('global', 'POSTGRES_PASSWORD'),
        'AIRFLOW_USER':    ('literal', 'admin'),
        'AIRFLOW_PASS':    ('global', 'AIRFLOW_WWW_USER_PASSWORD'),
        'SUPERSET_USER':   ('literal', 'admin'),
        'SUPERSET_PASS':   ('global', 'SUPERSET_ADMIN_PASSWORD'),
        'VERISIM_DB_USER': ('global', 'VERISIM_POSTGRES_USER'),
        'VERISIM_DB_PASS': ('global', 'VERISIM_POSTGRES_PASSWORD'),
    },
}


def sync_explicit_env(target_dir: Path, aliases: Dict[str, Tuple[str, str]],
                      global_vars: Dict[str, str]) -> Tuple[int, int]:
    """Sync the NAMED global.env keys into a non-stack harness .env.

    Unlike sync_service_env this does not rebuild the file: a harness .env is a
    flat template filled once by install.sh from .env.example, and its other
    lines are the harness's own configuration. Only the keys named in `aliases`
    are rewritten in place (or appended when absent), keeping the file's order
    and every other line byte-for-byte. A line whose existing value carries an
    override comment (is_intentional_override) is left alone. The write goes
    through the same 0600 atomic path as a stack .env (write_env_0600).

    Returns (updated_count, added_count).
    """
    target_name = target_dir.name
    env_path = target_dir / '.env'

    print(f"\nProcessing: {target_name} (explicit include list)", flush=True)

    if not env_path.exists():
        print("  .env file does not exist — nothing to sync (install.sh seeds it from .env.example)", flush=True)
        return 0, 0

    values: Dict[str, str] = {}
    for local_key in sorted(aliases):
        kind, source = aliases[local_key]
        if kind == 'global':
            if source not in global_vars:
                print(f"  [WARN] {local_key}: {source} is not in global.env — left unchanged", flush=True)
                continue
            values[local_key] = global_vars[source]
        elif kind == 'literal':
            values[local_key] = source
        else:
            raise ValueError(f"EXPLICIT_ENV_TARGETS[{target_name!r}][{local_key!r}]: unknown source kind {kind!r}")

    lines = env_path.read_text(encoding='utf-8').splitlines()
    out: List[str] = []
    seen = set()
    updated_count = 0

    for original in lines:
        trimmed = original.strip()
        match = None
        if trimmed and not trimmed.startswith('#'):
            match = re.match(r'^([^#=]+?)=(.*?)(?:\s*#.*)?$', trimmed)
        key = match.group(1).strip() if match else None
        if key in values and key not in seen:
            seen.add(key)
            new_value = values[key]
            old_value = match.group(2).strip()
            if old_value.startswith('"') and old_value.endswith('"'):
                old_value = old_value[1:-1]
            elif old_value.startswith("'") and old_value.endswith("'"):
                old_value = old_value[1:-1]
            comment_match = re.search(r'#\s*(.+)$', trimmed)
            comment = comment_match.group(1).strip() if comment_match else ""
            if old_value == new_value:
                print(f"  Unchanged: {key}", flush=True)
                out.append(original)
            elif comment and is_intentional_override(comment):
                print(f"  Preserved override: {key} = {shown(key, old_value)} (comment indicates intentional)", flush=True)
                out.append(original)
            else:
                print(f"  Updated: {key} = {shown(key, old_value)} -> {shown(key, new_value)}", flush=True)
                if comment:
                    # A credential line carries no trailing comment (a `grep | cut`
                    # consumer would take it as part of the value), so the comment
                    # is not carried across an update.
                    print(f"  (dropped the trailing comment on {key})", flush=True)
                out.append(f"{key}={new_value}")
                updated_count += 1
        else:
            out.append(original)

    added_count = 0
    for key in sorted(values):
        if key in seen:
            continue
        print(f"  Added: {key} = {shown(key, values[key])}", flush=True)
        out.append(f"{key}={values[key]}")
        added_count += 1

    err = write_env_0600(env_path, out)
    if err:
        print(f"  [ERROR] {err}", flush=True)
        print(f"  Skipping {target_name}", flush=True)
        return 0, 0

    print(f"  [OK] Synced: {updated_count} updated, {added_count} added", flush=True)
    return updated_count, added_count


def main():
    """Main function."""
    # Get script directory
    script_dir = Path(__file__).parent.resolve()
    global_env_path = script_dir / "global.env"
    
    # Check if global.env exists
    if not global_env_path.exists():
        print(f"Error: Global environment file not found: {global_env_path}", file=sys.stderr)
        sys.exit(1)
    
    print(f"Reading global variables from: {global_env_path}", flush=True)
    
    # Parse global.env file
    global_vars, global_var_order = parse_env_file(global_env_path)
    
    print(f"Found {len(global_vars)} global variables", flush=True)
    
    # Find all service directories
    service_dirs = [
        d for d in script_dir.iterdir()
        if d.is_dir()
        and d.name not in ['dockge', 'containerd']
        and (d / 'compose.yaml').exists()
    ]
    
    print(f"\nFound {len(service_dirs)} service directories", flush=True)
    
    total_updated = 0
    total_added = 0
    failed_services = []
    
    for service_dir in sorted(service_dirs):
        try:
            updated, added = sync_service_env(service_dir, global_vars, global_var_order)
            total_updated += updated
            total_added += added
        except Exception as e:
            service_name = service_dir.name
            print(f"\n[ERROR] Unexpected error processing {service_name}: {e}", flush=True)
            failed_services.append(service_name)
            continue

    # Harness targets from the explicit include list (see EXPLICIT_ENV_TARGETS).
    # They are NOT discovered by the compose.yaml heuristic above: each is here
    # because it has no compose.yaml yet still reads an .env that must follow
    # global.env. t_fe015eea.
    for target_name in sorted(EXPLICIT_ENV_TARGETS):
        target_dir = script_dir / target_name
        if not target_dir.is_dir():
            print(f"\nNote: explicit env target {target_name}/ is not in this tree — skipped", flush=True)
            continue
        try:
            updated, added = sync_explicit_env(target_dir, EXPLICIT_ENV_TARGETS[target_name], global_vars)
            total_updated += updated
            total_added += added
        except Exception as e:
            print(f"\n[ERROR] Unexpected error processing {target_name}: {e}", flush=True)
            failed_services.append(target_name)
            continue

    print("\n" + "=" * 40, flush=True)
    if failed_services:
        print(f"Sync completed with {len(failed_services)} error(s)!", flush=True)
        print(f"Failed services: {', '.join(failed_services)}", flush=True)
    else:
        print("Sync completed successfully!", flush=True)
    print("=" * 40, flush=True)
    print(f"Total: {total_updated} updated, {total_added} added", flush=True)


if __name__ == "__main__":
    main()

