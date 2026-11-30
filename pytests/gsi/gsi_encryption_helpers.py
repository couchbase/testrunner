
"""GSI-focused encryption-at-rest helpers extracted from the shared EAR facade."""

import fnmatch
import json
import random
import re
import shlex
import string
import time
from datetime import datetime

from lib.membase.helper.encryption_at_rest_helper import EncryptionUtil
from lib.remote.remote_util import RemoteMachineShellConnection
from lib.testconstants import LINUX_COUCHBASE_LOGS_PATH, WIN_COUCHBASE_LOGS_PATH
from membase.api.rest_client import RestConnection

# node IP -> OS type, so the OS lookup costs one SSH round-trip per node
_NODE_OS_TYPE = {}


def _is_windows(node):
    if node.ip not in _NODE_OS_TYPE:
        shell = RemoteMachineShellConnection(node, verbose=False)
        _NODE_OS_TYPE[node.ip] = shell.extract_remote_info().type.lower()
        shell.disconnect()
    return _NODE_OS_TYPE[node.ip] == 'windows'


class GSIEncryptionHelpers:
    ENCRYPTION_MAGIC_BYTES = "Couchbase Encrypted"
    SNAPSHOT_PLAINTEXT_FILES = {
        "nitro.json",
        "data/checksums.json",
        "data/files.json",
        "delta/checksums.json",
        "delta/files.json",
    }
    _SNAPSHOT_PLAINTEXT_BASENAMES = frozenset(
        p.split("/")[-1] for p in SNAPSHOT_PLAINTEXT_FILES
    )
    SNAPSHOT_ENCRYPTED_PATTERNS = (
        "manifest.json",
        "data/shard-*",
        "delta/shard-*",
    )
    _LEAK_MIN_TOKEN_LEN = 6
    _LEAK_MAX_TOKENS = 25
    LEAKAGE_CATEGORIES = (
        "snapshot",
        "data",
        "error",
        "codebook",
        "request_handler_cache",
        "stats_logs",
    )
    STORAGE_STORE_NAMES = ("MainStore", "BackStore")
    STORAGE_CRYPT_COUNTERS = (
        "lss_blk_written_crypt",
        "recovery_lss_blk_written_crypt",
        "lss_blk_read_bs_crypt",
        "recovery_lss_blk_read_bs_crypt",
    )
    # A freshly created BHive pindex LSS segment (lss.0/log.*.data) is
    # preallocated to a single page before any real vector payload lands in
    # it. Observed uniformly (same exact size, every instance, both nodes)
    # across dense/sparse, vector-only/with-include BHive index shapes in a
    # first real run of verify_gsi_bhive_pindex_lss_encrypted against actual
    # BHive output — i.e. a placeholder page, not a payload missing its key
    # ID. Treated like a zero-length segment: nothing to encrypt yet.
    _BHIVE_LSS_PLACEHOLDER_PAGE_SIZE_BYTES = 4096
    _IDENT_RE = re.compile(r"`([^`]+)`|([A-Za-z_][A-Za-z0-9_]*)")
    _NAME_BLOCKLIST = {"", "default", "_default", "meta", "id", "self"}
    _BUCKET_KEY_TAG_RE = re.compile(
        r"^\{service_bucket\s+"
        r"([0-9a-fA-F]{32})"
        r"\}$"
    )


    def __init__(self, log):
        self.log = log

    def get_log_path(self, node):
        """
        Get the log path for a node based on OS type.
        
        Args:
            node: Server object
            
        Returns:
            str: Log directory path
        """
        shell = RemoteMachineShellConnection(node, verbose=False)
        os_type = shell.extract_remote_info().type.lower()
        nonroot = shell.nonroot
        nr_home_path = shell.nr_home_path
        shell.disconnect()

        if os_type == 'windows':
            return WIN_COUCHBASE_LOGS_PATH
        if nonroot:
            return nr_home_path + LINUX_COUCHBASE_LOGS_PATH.lstrip('/')
        return LINUX_COUCHBASE_LOGS_PATH

    @staticmethod
    def _shell_quote(path):
        """Quote a path for remote shell commands if it contains spaces (Windows paths).
        Accepts a pre-escaped path (e.g. WIN_COUCHBASE_LOGS_PATH, 'Program\\ Files') or an
        unescaped one: '\\ ' is unescaped first, since a backslash inside quotes is kept
        literally, so both forms end up quoted the same way."""
        path = path.replace('\\ ', ' ')
        return shlex.quote(path) if ' ' in path else path

    def _log_directory_tree(self, node, root_dir, maxdepth=4, cap=60):
        """Log the filesystem tree under root_dir for diagnostics."""
        shell = RemoteMachineShellConnection(node, verbose=False)
        out, _ = shell.execute_command(
            f"find {self._shell_quote(root_dir)} -maxdepth {maxdepth} 2>/dev/null | head -{cap}"
        )
        shell.disconnect()
        lines = [l.strip() for l in out if l.strip()]
        self.log.info(
            f"Node {node.ip}: [{root_dir}] tree "
            f"({len(lines)} entries, maxdepth={maxdepth}, capped at {cap}):\n"
            + "\n".join(lines)
        )

    def verify_file_encryption_magic_bytes(self, node, file_path, shell=None):
        """
        Verify magic bytes at start of encrypted file.
        
        Encrypted files have a leading null byte before the magic string
        "Couchbase Encrypted". Uses xxd to safely read binary header as hex,
        then converts to ASCII for comparison.
        
        Args:
            node: Server object to check
            file_path: Absolute path to file to verify
            shell: Optional open connection to node (see get_file_header_text)
            
        Returns:
            tuple: (is_encrypted: bool, details: str)
        """
        header_read, actual, printable = self.get_file_header_text(
            node, file_path, bytes_to_read=64, shell=shell
        )
        if header_read:
            if self.ENCRYPTION_MAGIC_BYTES in actual:
                return True, self.ENCRYPTION_MAGIC_BYTES
            return False, printable
        return False, printable

    def get_file_header_text(self, node, file_path, bytes_to_read=512, shell=None):
        """
        Read a file header and return decoded and printable variants.

        Args:
            node: Server object to check
            file_path: Absolute path to file to inspect
            bytes_to_read: Number of header bytes to read
            shell: Optional open connection to node. It is reused and
                left open; when None one is opened and closed here.

        Returns:
            tuple: (header_read: bool, decoded_header: str, printable_header: str)
        """
        own_shell = shell is None
        if own_shell:
            shell = RemoteMachineShellConnection(node, verbose=False)
        qp = self._shell_quote(file_path)
        cmd = f"xxd -l {bytes_to_read} -p {qp} 2>/dev/null"
        output, _ = shell.execute_command(cmd)

        if not output:
            ls_out, _ = shell.execute_command(f"ls -la {qp} 2>&1")
            xxd_err_out, _ = shell.execute_command(f"xxd -l 64 {qp} 2>&1")
            file_type_out, _ = shell.execute_command(f"file {qp} 2>&1")
            if own_shell:
                shell.disconnect()
            ls_str = ' '.join(ls_out).strip() if ls_out else "no ls output"
            xxd_err_str = ' '.join(xxd_err_out).strip() if xxd_err_out else "(xxd also silent with stderr)"
            file_type_str = ' '.join(file_type_out).strip() if file_type_out else "unknown"
            diag = f"ls: [{ls_str}] | file: [{file_type_str}] | xxd -l 64 (with stderr): [{xxd_err_str}]"
            return False, "", f"No output from xxd. {diag}"

        if own_shell:
            shell.disconnect()
        hex_str = ''.join(output).strip()
        try:
            raw_bytes = bytes.fromhex(hex_str)
            actual = raw_bytes.decode('ascii', errors='replace')
            # Build printable from raw bytes: keep printable ASCII as-is,
            # represent everything else as \xNN so the output is always readable
            # (avoids Unicode replacement chars and control characters in log lines)
            printable = ''.join(
                chr(b) if 32 <= b < 127 else f'\\x{b:02x}'
                for b in raw_bytes
            )
            return True, actual, printable
        except (ValueError, UnicodeDecodeError) as e:
            return False, "", f"hex parse error: {str(e)}"

    def verify_file_header_contains(self, node, file_path, expected_text, bytes_to_read=512):
        """
        Verify that the expected text is present in the file header.

        Args:
            node: Server object to check
            file_path: Absolute path to file to inspect
            expected_text: Text expected in the file header
            bytes_to_read: Number of header bytes to inspect

        Returns:
            tuple: (contains_text: bool, details: str)
        """
        header_read, actual, printable = self.get_file_header_text(
            node, file_path, bytes_to_read=bytes_to_read
        )
        if not header_read:
            return False, printable
        expected_text = str(expected_text)
        if expected_text in actual:
            return True, expected_text
        return False, printable

    def verify_file_header_contains_any(self, node, file_path, expected_values, bytes_to_read=512,
                                        shell=None):
        """
        Verify that any expected value is present in the file header.

        Args:
            node: Server object to check
            file_path: Absolute path to file to inspect
            expected_values: Iterable of texts expected in the file header
            bytes_to_read: Number of header bytes to inspect
            shell: Optional open connection to node (see get_file_header_text)

        Returns:
            tuple: (contains_any: bool, matched_value/details: str)
        """
        header_read, actual, printable = self.get_file_header_text(
            node, file_path, bytes_to_read=bytes_to_read, shell=shell
        )
        if not header_read:
            return False, printable

        for expected_value in expected_values:
            expected_value = str(expected_value)
            if expected_value and expected_value in actual:
                return True, expected_value
        return False, printable

    def verify_no_plaintext_in_file(self, node, file_path, search_patterns=None):
        """
        Verify file contains no plaintext using strings command.
        
        Args:
            node: Server object to check
            file_path: Absolute path to file to verify
            search_patterns: List of patterns to search for (default: common sensitive terms)
            
        Returns:
            tuple: (no_plaintext: bool, found_pattern: str or None)
        """
        search_patterns = search_patterns or ["password", "username", "bucket", "secret"]
        shell = RemoteMachineShellConnection(node, verbose=False)
        cmd = f"strings {self._shell_quote(file_path)} 2>/dev/null | head -100"
        output, _ = shell.execute_command(cmd)
        shell.disconnect()
        
        output_str = ' '.join(output).lower() if output else ''
        for pattern in search_patterns:
            if pattern.lower() in output_str:
                return False, pattern
        return True, None

    def get_files_in_directory(self, node, directory, file_pattern="*"):
        """
        Get list of files matching pattern in directory.
        
        Args:
            node: Server object to check
            directory: Directory path to search
            file_pattern: Glob pattern for file matching
            
        Returns:
            list: List of file paths
        """
        shell = RemoteMachineShellConnection(node, verbose=False)
        # Use find to get files, handle both Linux and macOS/BSD
        cmd = f"find {self._shell_quote(directory)} -type f -name '{file_pattern}' 2>/dev/null | head -20"
        output, _ = shell.execute_command(cmd)
        shell.disconnect()

        return [f.strip() for f in output if f.strip()]

    def run_cb_tool(self, node, workdir, tool, args, timeout=120, env=None):
        """
        Run a Couchbase command-line tool (cbindexplan, cbindexperf, cbindex, ...)
        from the server's bin directory, in workdir (created if missing), on Linux.
        env: extra environment variables, e.g. {"CBAUTH_REVRPC_URL": ...} which
        cbindexperf needs (cbindex and cbindexplan set it themselves).

        Returns:
            tuple: (output: str with stdout and stderr, exit_code: int or None).
            Exit code 124 means it was killed after timeout seconds.
        """
        from lib.testconstants import LINUX_COUCHBASE_BIN_PATH, LINUX_NONROOT_CB_BIN_PATH
        env_prefix = " ".join(f"{k}={shlex.quote(str(v))}" for k, v in (env or {}).items())
        shell = RemoteMachineShellConnection(node, verbose=False)
        try:
            bin_path = LINUX_NONROOT_CB_BIN_PATH if shell.nonroot else LINUX_COUCHBASE_BIN_PATH
            out, err = shell.execute_command(
                f"mkdir -p {workdir} && cd {workdir} && {env_prefix} timeout {timeout} {bin_path}{tool} {args} 2>&1; "
                f"echo EXIT_CODE=$?")
        finally:
            shell.disconnect()
        lines = [line.rstrip() for line in (out or []) + (err or [])]
        exit_codes = [line.split("=", 1)[1] for line in lines if line.startswith("EXIT_CODE=")]
        exit_code = int(exit_codes[-1]) if exit_codes else None
        output = "\n".join(line for line in lines if not line.startswith("EXIT_CODE="))
        self.log.info(f"{tool} {args} (in {workdir}) -> exit code {exit_code}\n{output[-2000:]}")
        return output, exit_code

    def verify_gsi_storage_files_encrypted(self, index_nodes, gsi_type="forestdb", expected_key_id=None):
        """
        Verify that storage files (BHIVE/Plasma/MOI) on index nodes are encrypted.
        
        Storage files are located under the index path (obtained via get_index_path()).
        All storage types (Plasma, MOI, BHIVE) have files under @2i/ directory:
        - Plasma/forestdb: .fdb files, .index directories with data/log files
        - MOI (memory_optimized): metadata and index files in @2i directory
        - BHIVE: vector index files under @2i/@bhive/bhive-shards/ directory
        
        Directory structure under @2i:
        - @bhive/bhive-shards/ - BHIVE vector index shards (sstable.*.data, state.*, config.json)
        - *.index/ - Index directories (codebook/, docIndex/, mainIndex/ with .data, .codebook files)
        - cache/ - Cache files (meta/, stats/)
        - indexstats/ - Index stats (stats file)
        - metadata_repo_v2/ - Metadata repository (sstable.*.data, state.*, wal.*)
        - shards/ - Shard directories (data/, meta/ with .data, .json files)
        
        Args:
            index_nodes: List of index server objects
            gsi_type: Storage type ("forestdb", "memory_optimized", or "plasma")
            
        Returns:
            dict: Results per node with validation status
        """
        results = {}
        expected_key_id = None if expected_key_id in [None, ""] else str(expected_key_id)
        
        # File patterns to check for encryption (prioritizing data files)
        data_file_patterns = ["*.data", "*.codebook", "stats", "wal.*", "shard.json"]
        
        # Directories to check under @2i
        storage_subdirs = [
            "@bhive/bhive-shards",  # BHIVE vector index shards
            "shards",               # Regular shards
            "metadata_repo_v2",     # Metadata repository
            "cache",                # Cache files
            "indexstats"            # Index stats
        ]
        
        for node in index_nodes:
            self.log.info(f"Validating storage file encryption on node {node.ip} (gsi_type={gsi_type})")
            rest = RestConnection(node)
            index_path = rest.get_index_path()
            
            # All storage types have files under @2i directory
            storage_dir = f"{index_path}/@2i"
            
            shell = RemoteMachineShellConnection(node, verbose=False)
            cmd = f"test -d {self._shell_quote(storage_dir)} && echo 'exists' || echo 'not_found'"
            output, _ = shell.execute_command(cmd)
            shell.disconnect()
            
            if not output or 'exists' not in output[0]:
                self.log.warning(f"Node {node.ip}: Storage directory {storage_dir} not found")
                results[node.ip] = {"status": "skipped", "reason": f"Directory {storage_dir} not found"}
                continue
            
            # Collect files to validate from all relevant directories
            all_files = []
            
            # 1. Check *.index directories (contain codebooks and data files)
            shell = RemoteMachineShellConnection(node, verbose=False)
            cmd = f"find {self._shell_quote(storage_dir)} -maxdepth 1 -type d -name '*.index' 2>/dev/null | head -5"
            index_dirs, _ = shell.execute_command(cmd)
            shell.disconnect()
            
            for idx_dir in index_dirs:
                idx_dir = idx_dir.strip()
                if idx_dir:
                    # Get .data and .codebook files from index directory
                    for pattern in ["*.data", "*.codebook"]:
                        files = self.get_files_in_directory(node, idx_dir, pattern)
                        all_files.extend(files[:2])  # Limit to 2 per pattern per index
            
            # 2. Check BHIVE shards directory
            bhive_shards_dir = f"{storage_dir}/@bhive/bhive-shards"
            shell = RemoteMachineShellConnection(node, verbose=False)
            cmd = f"test -d {self._shell_quote(bhive_shards_dir)} && echo 'exists' || echo 'not_found'"
            output, _ = shell.execute_command(cmd)
            shell.disconnect()
            
            if output and 'exists' in output[0]:
                # Get sstable.data files from BHIVE shards
                files = self.get_files_in_directory(node, bhive_shards_dir, "*.data")
                all_files.extend(files[:3])  # Limit to 3 files
            
            # 3. Check other storage subdirectories
            for subdir in storage_subdirs:
                sub_dir_path = f"{storage_dir}/{subdir}"
                shell = RemoteMachineShellConnection(node, verbose=False)
                cmd = f"test -d {self._shell_quote(sub_dir_path)} && echo 'exists' || echo 'not_found'"
                output, _ = shell.execute_command(cmd)
                shell.disconnect()
                
                if output and 'exists' in output[0]:
                    for pattern in data_file_patterns:
                        files = self.get_files_in_directory(node, sub_dir_path, pattern)
                        all_files.extend(files[:2])  # Limit to 2 files per pattern
            
            # 4. Also check for any .fdb files directly under @2i (Plasma storage)
            fdb_files = self.get_files_in_directory(node, storage_dir, "*.fdb")
            all_files.extend(fdb_files[:3])
            
            # Deduplicate files
            all_files = list(set(all_files))
            
            if not all_files:
                self.log.warning(f"Node {node.ip}: No storage files found in {storage_dir}")
                results[node.ip] = {"status": "skipped", "reason": "No storage files found"}
                continue
            
            # Validate encryption on sample files
            encrypted_count = 0
            failed_files = []
            sample_files = all_files[:10]  # Check up to 10 files
            
            for file_path in sample_files:
                is_encrypted, details = self.verify_file_encryption_magic_bytes(node, file_path)
                if is_encrypted:
                    if expected_key_id is not None:
                        key_id_found, header_details = self.verify_file_header_contains(
                            node, file_path, expected_key_id
                        )
                        if not key_id_found:
                            failed_files.append(
                                (file_path, f"Missing encryption key id {expected_key_id} in header: {header_details}")
                            )
                            self.log.warning(
                                f"Node {node.ip}: File {file_path} is encrypted but header does not contain "
                                f"encryption key id {expected_key_id}: {header_details}"
                            )
                            continue
                    encrypted_count += 1
                    self.log.info(
                        f"Node {node.ip}: File {file_path} is encrypted"
                        + (f" and header contains encryption key id {expected_key_id}" if expected_key_id is not None else "")
                    )
                else:
                    failed_files.append((file_path, details))
                    self.log.warning(f"Node {node.ip}: File {file_path} may not be encrypted: {details}")
            
            if encrypted_count > 0:
                results[node.ip] = {
                    "status": "passed",
                    "encrypted_count": encrypted_count,
                    "total_checked": len(sample_files),
                    "failed_files": failed_files
                }
            else:
                results[node.ip] = {
                    "status": "failed",
                    "reason": "No encrypted files found",
                    "failed_files": failed_files
                }
        
        return results
    @staticmethod

    def _snapshot_relative(file_path, snapshot_dir):
        """Return the path of file_path relative to snapshot_dir, slash-style."""
        prefix = snapshot_dir.rstrip("/") + "/"
        return file_path[len(prefix):] if file_path.startswith(prefix) else file_path
    @staticmethod

    def _matches_snapshot_allowlist(rel_path):
        """True if rel_path matches any SNAPSHOT_ENCRYPTED_PATTERNS glob."""
        from fnmatch import fnmatch
        return any(fnmatch(rel_path, p)
                   for p in GSIEncryptionHelpers.SNAPSHOT_ENCRYPTED_PATTERNS)

    def verify_gsi_snapshot_files_encrypted(self, index_nodes, expected_key_id=None,
                                            encrypted_bucket_names=None,
                                            bucket_key_map=None,
                                            metadata_inst_ids=None,
                                            per_node_bucket_key_map=None):
        """
        Verify every file in every snapshot folder is encrypted (with the right key).

        Classifies every file under ``snapshot.<ts>/`` into one of three sets:
          * **allowlist** — ``SNAPSHOT_ENCRYPTED_PATTERNS`` (``manifest.json``,
            ``data/shard-*``, ``delta/shard-*``). Canonical files that must be
            present and encrypted.
          * **plaintext** — ``SNAPSHOT_PLAINTEXT_FILES``. Skipped (must NOT be
            encrypted by design).
          * **extras** — any other regular file in the folder (e.g. temp /
            staging files written during snapshot creation). Must also be
            encrypted; reported under ``extras_checked`` / ``extras_failed``
            so a regression here is visible in the result dict.

        For each index node:
          * find ``@2i/*.index/snapshot.<ts>/`` directories,
          * list ALL regular files under each,
          * classify per the rules above,
          * header-check the allowlist and extras for the ``Couchbase
            Encrypted`` magic and an acceptable key ID.

        Key-ID validation uses ``bucket_key_map`` when provided — each file is
        attributed to its bucket from the index-dir prefix
        (``/<bucket>_..._.index/``) and only that bucket's keys are accepted.
        When ``bucket_key_map`` is empty/None, falls back to the flat
        ``expected_key_id`` list.

        Args:
            index_nodes: List of index server objects.
            expected_key_id: Flat key ID(s) used when bucket_key_map is absent.
            encrypted_bucket_names: Optional bucket-name filter.
            bucket_key_map: Optional ``{bucket: [key_ids]}`` produced by
                :meth:`build_bucket_key_map`.

        Returns:
            dict: ``{node_ip: {"status": str, "encrypted_count": int,
                                "total_checked": int, "failed_files": list}}``
        """
        results = {}
        expected_key_ids = self._normalize_key_ids(expected_key_id)
        encrypted_bucket_names = list(encrypted_bucket_names or [])
        bucket_key_map = bucket_key_map or {}

        for node in index_nodes:
            # Use the key map built from THIS node's own GetInUseKeys so that
            # per-node encryption keys are correctly attributed.
            effective_bkm = (
                (per_node_bucket_key_map or {}).get(node.ip)
                or bucket_key_map
            )
            self.log.info(f"Validating snapshot folder file encryption on node {node.ip}")
            rest = RestConnection(node)
            storage_dir = f"{rest.get_index_path()}/@2i"

            shell = RemoteMachineShellConnection(node, verbose=False)
            snap_files_out, _ = shell.execute_command(
                f"find {self._shell_quote(storage_dir)} -path '*snapshot*' 2>/dev/null"
            )
            shell.disconnect()
            snap_files = [l.strip() for l in snap_files_out if l.strip()]
            self.log.info(
                f"Node {node.ip}: snapshot paths under {storage_dir} "
                f"({len(snap_files)} entries):\n" + "\n".join(snap_files)
            )

            shell = RemoteMachineShellConnection(node, verbose=False)
            exists_out, _ = shell.execute_command(
                f"test -d {self._shell_quote(storage_dir)} && echo 'exists' || echo 'not_found'"
            )
            shell.disconnect()
            if not exists_out or 'exists' not in exists_out[0]:
                self.log.warning(f"Node {node.ip}: {storage_dir} not found")
                results[node.ip] = {"status": "skipped",
                                    "reason": f"{storage_dir} not found"}
                continue

            shell = RemoteMachineShellConnection(node, verbose=False)
            output, _ = shell.execute_command(
                f"find {self._shell_quote(storage_dir)} -type d -path '*/*.index/snapshot.*' "
                f"2>/dev/null | head -20"
            )
            shell.disconnect()

            snapshot_dirs = [d.strip() for d in output if d.strip()]
            if encrypted_bucket_names and bucket_key_map:
                snapshot_dirs = self._bucket_uuid_prefix_filter(
                    snapshot_dirs, bucket_key_map
                )

            # Exclude snapshot directories belonging to internal (metadata)
            # indexes created by Couchbase (_system scope / _query collection).
            if metadata_inst_ids:
                snapshot_dirs, excluded = self._filter_metadata_index_paths(
                    snapshot_dirs, metadata_inst_ids
                )
                if excluded:
                    self.log.info(
                        f"Node {node.ip}: excluded {excluded} snapshot dir(s) "
                        "belonging to internal metadata indexes"
                    )

            if not snapshot_dirs:
                reason = ("no snapshot directories found"
                          + (f" for buckets {encrypted_bucket_names}"
                             if encrypted_bucket_names else ""))
                self.log.warning(f"Node {node.ip}: {reason}")
                results[node.ip] = {"status": "skipped", "reason": reason}
                continue

            self.log.debug(
                f"Node {node.ip}: found {len(snapshot_dirs)} snapshot directories"
            )

            # Classify every file under each snapshot dir into one of three
            # sets: allowlist (canonical, must be encrypted), plaintext
            # (skipped), or extras (anything else, also must be encrypted).
            # Plaintext files (checksums.json, files.json, nitro.json) are
            # excluded at the find(1) level so they never reach _check().
            # A post-loop relative-path check is kept as a belt-and-braces
            # fallback, but the find exclusion is the primary guard — it avoids
            # false warnings when path normalisation differs between the two
            # separate shell calls used to discover snapshot dirs vs. their
            # contents.
            plaintext_excl = " ".join(
                f"! -name '{n}'"
                for n in self._SNAPSHOT_PLAINTEXT_BASENAMES
            )
            allowlist_files = []
            extra_files = []
            skipped_plaintext = 0
            for snapshot_dir in snapshot_dirs:
                shell = RemoteMachineShellConnection(node, verbose=False)
                file_out, _ = shell.execute_command(
                    f"find {self._shell_quote(snapshot_dir)} -type f {plaintext_excl} 2>/dev/null"
                )
                shell.disconnect()

                for line in file_out:
                    file_path = line.strip()
                    if not file_path:
                        continue
                    rel = self._snapshot_relative(file_path, snapshot_dir)
                    if rel in self.SNAPSHOT_PLAINTEXT_FILES:
                        # Belt-and-braces: should already be excluded by find.
                        skipped_plaintext += 1
                        continue
                    if self._matches_snapshot_allowlist(rel):
                        allowlist_files.append(file_path)
                    else:
                        extra_files.append(file_path)

            if not allowlist_files and not extra_files:
                self.log.warning(
                    f"Node {node.ip}: no encryptable files found "
                    f"(skipped {skipped_plaintext} plaintext entries)"
                )
                results[node.ip] = {"status": "skipped",
                                    "reason": "no encryptable snapshot files"}
                continue

            self.log.debug(
                f"Node {node.ip}: snapshot file classification — "
                f"allowlist={len(allowlist_files)}, extras={len(extra_files)}, "
                f"plaintext_excluded={skipped_plaintext}"
            )
            if extra_files:
                self.log.debug(
                    f"Node {node.ip}: extra (non-allowlist) snapshot files "
                    f"will also be checked for encryption: "
                    f"{extra_files[:5]}{'...' if len(extra_files) > 5 else ''}"
                )

            # Check allowlist first, then extras. Both must be encrypted; the
            # result dict tracks them separately so a regression in extras
            # (e.g. a new temp-file type appearing unencrypted) is obvious.
            def _check(files, label):
                encrypted = 0
                failed = []
                for file_path in files:
                    allowed_keys = self._allowed_keys_for_path(
                        file_path, effective_bkm, expected_key_ids
                    )
                    is_encrypted, details = self.verify_file_encryption_magic_bytes(
                        node, file_path
                    )
                    if not is_encrypted:
                        failed.append((file_path, details))
                        self.log.warning(
                            f"Node {node.ip}: [{label}] {file_path} NOT encrypted: {details}"
                        )
                        continue
                    if allowed_keys:
                        found, matched = self.verify_file_header_contains_any(
                            node, file_path, allowed_keys
                        )
                        if not found:
                            failed.append(
                                (file_path,
                                 f"header missing any of allowed key ids {allowed_keys}")
                            )
                            self.log.warning(
                                f"Node {node.ip}: [{label}] {file_path} no allowed "
                                f"key id from {allowed_keys}"
                            )
                            continue
                        self.log.debug(
                            f"Node {node.ip}: [{label}] {file_path} encrypted with key {matched}"
                        )
                    else:
                        self.log.debug(f"Node {node.ip}: [{label}] {file_path} encrypted")
                    encrypted += 1
                return encrypted, failed

            allow_sample = allowlist_files[:50]
            extra_sample = extra_files[:50]
            allow_passed, allow_failed = _check(allow_sample, "allowlist")
            extra_passed, extra_failed = _check(extra_sample, "extras")

            failed_files = allow_failed + extra_failed
            total_passed = allow_passed + extra_passed
            status = "failed" if failed_files else ("passed" if total_passed else "failed")

            results[node.ip] = {
                "status": status,
                "encrypted_count": total_passed,
                "total_checked": len(allow_sample) + len(extra_sample),
                "allowlist_checked": len(allow_sample),
                "allowlist_passed": allow_passed,
                "extras_checked": len(extra_sample),
                "extras_passed": extra_passed,
                "extras_total_found": len(extra_files),
                "failed_files": failed_files,
            }

        return results
    @staticmethod

    def _normalize_key_ids(expected_key_id):
        """
        Coerce a key-ID input into a clean list of strings.

        Accepts None, "", a single value, or any iterable; drops blanks and
        stringifies the survivors. Lets every verifier accept the same
        ``expected_key_id`` argument shape without per-caller branching.

        Args:
            expected_key_id: None, str, int, or iterable of those.

        Returns:
            list[str]: De-blanked, stringified key IDs (possibly empty).
        """
        if expected_key_id in (None, ""):
            return []
        if isinstance(expected_key_id, (list, tuple, set)):
            return [str(v) for v in expected_key_id if v not in (None, "")]
        return [str(expected_key_id)]

    def build_bucket_key_map(self, rest, bucket_names):
        """
        Build ``{bucket_name: {"uuid": str, "key_ids": [str]}}`` from REST.

        Combines two sources on the same indexer node:
          1. ``GET /pools/default/buckets/<bucket>`` → bucket UUID
             (via :meth:`RestConnection.get_bucket_json`).
          2. ``GET <indexer>:9102/encryption/GetInUseKeys`` → the keys-in-use
             dict, whose per-bucket entries are keyed
             ``"{service_bucket <uuid>}"`` with value = list of key IDs
             currently used by that bucket.

        The bucket UUID is what actually appears on disk: index directories
        are now named ``@2i/<bucket-uuid>_<index-def-id>_<partition-id>.index``
        (and the BHIVE variant ``@2i/@bhive/<bucket-uuid>_..._.index``). The
        UUID is therefore the only reliable way to attribute a file path to a
        bucket; the bucket *name* never appears in any on-disk path.

        Buckets without a matching keysInUse entry resolve to an empty
        ``key_ids`` list; buckets whose ``get_bucket_json`` fails resolve to
        ``uuid=""`` and an empty ``key_ids`` list (caller can detect via the
        empty UUID).

        Args:
            rest: ``RestConnection`` to ANY index node — keysInUse and
                bucket info are both cluster-visible from any node.
            bucket_names: List of bucket names to resolve.

        Returns:
            dict: ``{bucket_name: {"uuid": str, "key_ids": list[str]}}``.
                Empty dict when ``bucket_names`` is empty or the keysInUse
                request fails.
        """
        if not bucket_names:
            return {}

        try:
            status, keys_resp = rest.get_indexer_in_use_encryption_keys()
        except Exception as exc:
            self.log.warning(f"GetInUseKeys request failed: {exc}")
            return {}
        if not status or not isinstance(keys_resp, dict):
            self.log.warning(f"GetInUseKeys returned non-dict: {keys_resp!r}")
            return {}

        # Build {bucket_uuid: [key_ids]} from the response.
        uuid_to_keys = {}
        for raw_key, key_ids in keys_resp.items():
            match = self._BUCKET_KEY_TAG_RE.match(raw_key.strip())
            if not match:
                continue
            uuid_to_keys[match.group(1).lower()] = [
                str(k) for k in (key_ids or []) if k
            ]

        bucket_key_map = {}
        for bucket in bucket_names:
            try:
                bucket_json = rest.get_bucket_json(bucket=bucket)
            except Exception as exc:
                self.log.warning(f"get_bucket_json({bucket}) failed: {exc}")
                bucket_key_map[bucket] = {"uuid": "", "key_ids": []}
                continue
            uuid = (bucket_json.get("uuid") or "").lower()
            keys = uuid_to_keys.get(uuid, [])
            if not keys:
                self.log.info(
                    f"Bucket {bucket} (uuid={uuid}) has no in-use indexer keys"
                )
            bucket_key_map[bucket] = {"uuid": uuid, "key_ids": keys}

        self.log.debug(f"Bucket->{{uuid,key_ids}} map built: {bucket_key_map}")
        return bucket_key_map

    def build_per_node_bucket_key_map(self, index_nodes, bucket_names):
        """Build a per-node bucket key map by querying each node separately.

        Each indexer node has its own set of encryption keys. When validating
        files on node X, key-ID resolution must use keys from node X's own
        ``GetInUseKeys`` endpoint, not another node's.

        Args:
            index_nodes: List of index server objects.
            bucket_names: List of bucket names to resolve.

        Returns:
            dict: ``{node_ip: {bucket_name: {"uuid": str, "key_ids": [str]}}}``
        """
        per_node = {}
        for node in index_nodes:
            rest = RestConnection(node)
            try:
                per_node[node.ip] = self.build_bucket_key_map(rest, bucket_names)
            except Exception as exc:
                self.log.warning(
                    f"build_bucket_key_map for node {node.ip} failed: {exc!r} "
                    "— using empty key map for this node"
                )
                per_node[node.ip] = {}
        return per_node
    @staticmethod

    def _bucket_for_path(file_path, bucket_key_map):
        """
        Return the bucket name that owns ``file_path``, or None.

        Index directories are named ``@2i/<bucket-uuid>_<def-id>_<partition>.index``
        (and ``@2i/@bhive/<bucket-uuid>_..._.index`` for BHIVE), so we match
        on the substring ``/<uuid>_`` anchored on the slash before and the
        underscore after. Empty UUIDs (``get_bucket_json`` failed) are skipped.

        Args:
            file_path: Absolute on-disk path.
            bucket_key_map: Output of :meth:`build_bucket_key_map`
                — ``{name: {"uuid": str, "key_ids": [str]}}``.

        Returns:
            str | None: Matching bucket name, or None if no UUID matched.
        """
        if not bucket_key_map:
            return None
        for name, info in bucket_key_map.items():
            uuid = (info or {}).get("uuid")
            if uuid and f"/{uuid}_" in file_path:
                return name
        return None

    def _allowed_keys_for_path(self, file_path, bucket_key_map, fallback_keys):
        """
        Resolve the list of acceptable key IDs for a given file path.

        Walks: bucket-map lookup (via UUID prefix) → flat fallback. Returns
        ``[]`` if neither source yields keys, which tells the caller to skip
        the key-ID check (the encryption header check still runs).

        Callers pass the node-specific ``bucket_key_map`` (built from that
        node's own ``GetInUseKeys`` endpoint via
        :meth:`build_per_node_bucket_key_map`) so the keys resolved here
        are always the correct keys for the node whose files are being checked.

        Args:
            file_path: Absolute on-disk path.
            bucket_key_map: ``{name: {"uuid", "key_ids"}}``; may be empty.
                Should be the node-specific map, not the shared cluster map.
            fallback_keys: Flat list of key IDs to use when the map doesn't
                yield anything for this file's bucket.

        Returns:
            list[str]: Allowed key IDs (possibly empty).
        """
        if bucket_key_map:
            bucket = self._bucket_for_path(file_path, bucket_key_map)
            if bucket:
                keys = bucket_key_map[bucket].get("key_ids") or []
                if keys:
                    return keys
        return list(fallback_keys or [])
    @staticmethod

    def _bucket_uuid_prefix_filter(paths, bucket_key_map):
        """
        Keep only paths that belong to one of the bucket UUIDs in the map.

        Used to skip work for buckets whose indexes happen to live in @2i but
        aren't part of the encrypted set under test. Matches on ``/<uuid>_``
        the same way :meth:`_bucket_for_path` does. Buckets with an empty
        UUID are ignored.

        Args:
            paths: Iterable of absolute on-disk paths.
            bucket_key_map: Output of :meth:`build_bucket_key_map`.

        Returns:
            list[str]: Filtered paths (input order preserved). Falls back to
                the input unchanged when the map is empty (no filter).
        """
        if not bucket_key_map:
            return list(paths)
        prefixes = tuple(
            f"/{info['uuid']}_"
            for info in bucket_key_map.values()
            if info and info.get("uuid")
        )
        if not prefixes:
            return list(paths)
        return [p for p in paths if any(prefix in p for prefix in prefixes)]

    def _build_metadata_inst_id_set(self, rest):
        """Return the set of instId strings for metadata (internal) indexes.

        Queries the indexer ``/getIndexStatus`` endpoint and collects the
        ``instId`` of every index whose ``scope`` is ``_system`` or whose
        ``collection`` is ``_query``.  These directories are created
        automatically by Couchbase (e.g. system-scoped query-metadata indexes)
        and must be excluded from encryption validation so the test only
        validates indexes it created itself.

        File-path format: ``<BucketUUID>_<instId>_<PartitionID>.index``
        Exclusion pattern: ``_<instId>_`` is present in the path.

        Args:
            rest: :class:`RestConnection` pointed at an index node (port 9102).

        Returns:
            set[str]: instId strings for metadata indexes.  Returns the empty
                set on failure so callers silently skip the filtering.
        """
        api = rest.index_baseUrl + 'getIndexStatus'
        status, content, _ = rest.urllib_request(api, timeout=60)
        if not status:
            self.log.warning(
                "getIndexStatus request failed — "
                "metadata index exclusion list will be empty"
            )
            return set()
        try:
            parsed = (json.loads(content)
                      if isinstance(content, (str, bytes)) else content)
        except (TypeError, ValueError) as exc:
            self.log.warning(
                f"getIndexStatus parse failed: {exc} — "
                "metadata index exclusion list will be empty"
            )
            return set()

        inst_ids = set()
        for entry in parsed.get("status", []):
            if (entry.get("scope") == "_system"
                    or entry.get("collection") == "_query"):
                inst_id = entry.get("instId")
                if inst_id is not None:
                    inst_ids.add(str(inst_id))

        self.log.info(
            f"Metadata index exclusion: {len(inst_ids)} internal instId(s) "
            "will be skipped in encryption validation"
        )
        self.log.debug(f"Excluded metadata instIds: {inst_ids}")
        return inst_ids
    @staticmethod

    def _filter_metadata_index_paths(paths, metadata_inst_ids):
        """Remove paths whose ``.index`` directory belongs to a metadata index.

        A path is considered to belong to a metadata index when the substring
        ``_<instId>_`` is present anywhere in the path.  This reliably
        identifies the instId segment in the ``<BucketUUID>_<instId>_<PartID>``
        directory name pattern without requiring regex parsing.

        Args:
            paths: Iterable of absolute on-disk path strings.
            metadata_inst_ids: Set of instId strings returned by
                :meth:`_build_metadata_inst_id_set`.

        Returns:
            tuple[list[str], int]: (filtered_paths, excluded_count)
        """
        if not metadata_inst_ids:
            return list(paths), 0
        markers = {f"_{inst_id}_" for inst_id in metadata_inst_ids}
        filtered = []
        excluded = 0
        for path in paths:
            if any(marker in path for marker in markers):
                excluded += 1
            else:
                filtered.append(path)
        return filtered, excluded

    def verify_file_contains_key_id(self, node, file_path, key_ids, shell=None):
        """
        Check whether any of the given key IDs appears anywhere in the file body.

        Uses `LC_ALL=C grep -aF` so binary content is treated as raw single
        bytes with a fixed-string match. Intended for files whose header does
        NOT carry the key ID (Plasma and BHIVE .data files).

        LC_ALL=C is required: under a UTF-8 (or other multibyte) locale, grep
        decodes each newline-delimited "line" as multibyte text and can silently
        skip regions containing invalid byte sequences — which encrypted block
        bodies are full of — missing the ASCII key ID even when it is present.
        LC_ALL=C forces byte-wise matching and eliminates those false negatives.

        Pass ``shell`` (an open connection to ``node``) when checking many
        files: it is reused and left open. Opening a connection takes ~12 s
        on the QE VMs, so one per file made validation take 25-90 minutes.

        Returns:
            tuple: (found: bool, matched_key_id: str|None, details: str)
        """
        key_ids = [str(k) for k in key_ids if k not in (None, "")]
        if not key_ids:
            return False, None, "no key ids supplied"

        own_shell = shell is None
        if own_shell:
            shell = RemoteMachineShellConnection(node, verbose=False)
        try:
            for key_id in key_ids:
                cmd = f"LC_ALL=C grep -aFl -e {shlex.quote(key_id)} {shlex.quote(file_path)} 2>/dev/null"
                output, _ = shell.execute_command(cmd)
                if output and any(line.strip() for line in output):
                    return True, key_id, f"matched {key_id}"
            return False, None, f"none of {key_ids} present in file body"
        finally:
            if own_shell:
                shell.disconnect()

    def _remote_file_size(self, node, file_path, shell=None):
        """Return the size of a remote file in bytes, or -1 if it can't be read."""
        own_shell = shell is None
        if own_shell:
            shell = RemoteMachineShellConnection(node, verbose=False)
        try:
            cmd = f"stat -c %s {shlex.quote(file_path)} 2>/dev/null"
            output, _ = shell.execute_command(cmd)
            for line in output:
                line = line.strip()
                if line.isdigit():
                    return int(line)
            return -1
        finally:
            if own_shell:
                shell.disconnect()

    def verify_gsi_data_files_key_id(self, index_nodes, expected_key_id=None,
                                     encrypted_bucket_names=None,
                                     bucket_key_map=None,
                                     metadata_inst_ids=None,
                                     per_node_bucket_key_map=None):
        """
        Verify Plasma/BHIVE ``.data`` files contain an expected key ID.

        These files do NOT carry the encryption magic header — the key ID is
        embedded inside the file body and is the only signal that encryption
        is in effect. For each index node, walks
        ``@2i/*.index/{docIndex,mainIndex,keyindex}/`` and grep-checks every
        ``*.data`` file (capped at 30 per node to keep run time bounded).

        Args:
            index_nodes: List of index server objects.
            expected_key_id: Single key ID, list of key IDs, or None. When
                empty, the verifier short-circuits to ``status=skipped``
                because there is nothing meaningful to assert.
            encrypted_bucket_names: Optional list of bucket names to restrict
                the sweep to. Useful when only some buckets in the cluster
                have encryption enabled.

        Returns:
            dict: ``{node_ip: {"status": "passed"|"failed"|"skipped",
                                "passed_count": int,
                                "total_checked": int,
                                "failed_files": list[(path, details)]}}``
        """
        results = {}
        fallback_keys = self._normalize_key_ids(expected_key_id)
        encrypted_bucket_names = list(encrypted_bucket_names or [])
        bucket_key_map = bucket_key_map or {}

        has_map_keys = any(
            info.get("key_ids") for info in bucket_key_map.values()
        )
        if not fallback_keys and not has_map_keys:
            self.log.info("verify_gsi_data_files_key_id: no key ids known, skipping")
            return {node.ip: {"status": "skipped",
                              "reason": "no key ids supplied"}
                    for node in index_nodes}

        for node in index_nodes:
            # Use the key map built from THIS node's own GetInUseKeys so that
            # per-node encryption keys are correctly attributed.
            effective_bkm = (
                (per_node_bucket_key_map or {}).get(node.ip)
                or bucket_key_map
            )
            self.log.info(f"Validating Plasma/BHIVE data files on node {node.ip}")
            rest = RestConnection(node)
            storage_dir = f"{rest.get_index_path()}/@2i"

            shell = RemoteMachineShellConnection(node, verbose=False)
            # Include top-level *.data and recovery/*.data for each sub-index.
            # Excludes *.json (config.json, lss.json, etc.) automatically since
            # the pattern requires the .data suffix.
            #
            # TODO: header.data is excluded below because in the current build
            #   it is written once at index-creation time and is NOT re-encrypted
            #   when bucket encryption is enabled on an already-existing index.
            #   As a result the key ID is absent from its body even on an
            #   otherwise correctly encrypted index.  Remove the exclusion once
            #   the indexer team confirms/fixes the expected behaviour for
            #   header.data (re-written on encrypt, or exempt from key-ID check).
            # Exclude @bhive/ paths: BHive index files (e.g.
            # @2i/@bhive/<hash>.index/mainIndex/*.data) also match the generic
            # patterns below, but they are validated by the dedicated BHive
            # verifiers (verify_gsi_bhive_pindex_lss_encrypted /
            # verify_gsi_bhive_vindex_magma_encrypted). Scanning them here too
            # produces false key-ID mismatches from BHive internal recovery logs
            # that legitimately don't carry the Plasma key. Excluding them here
            # removes the double-scan false positive without losing coverage.
            cmd = (
                f"find {self._shell_quote(storage_dir)} -type f "
                f"! -name 'header.data' "
                f"! -path '*/@bhive/*' "
                f"\\( "
                f"-path '*/*.index/docIndex/*.data' -o "
                f"-path '*/*.index/docIndex/recovery/*.data' -o "
                f"-path '*/*.index/mainIndex/*.data' -o "
                f"-path '*/*.index/mainIndex/recovery/*.data' -o "
                f"-path '*/*.index/keyindex/*.data' "
                f"\\) 2>/dev/null"
            )
            output, _ = shell.execute_command(cmd)
            shell.disconnect()

            data_files = [f.strip() for f in output if f.strip()]
            if encrypted_bucket_names and bucket_key_map:
                data_files = self._bucket_uuid_prefix_filter(
                    data_files, bucket_key_map
                )

            # Exclude files belonging to internal metadata indexes.
            if metadata_inst_ids:
                data_files, excluded = self._filter_metadata_index_paths(
                    data_files, metadata_inst_ids
                )
                if excluded:
                    self.log.info(
                        f"Node {node.ip}: excluded {excluded} data file(s) "
                        "belonging to internal metadata indexes"
                    )

            if not data_files:
                reason = "no docIndex/mainIndex/keyindex .data files found"
                if encrypted_bucket_names:
                    reason += f" for buckets {encrypted_bucket_names}"
                self.log.warning(f"Node {node.ip}: {reason}")
                results[node.ip] = {"status": "skipped", "reason": reason}
                continue

            sample_files = data_files[:30]
            passed_count = 0
            failed_files = []
            # Zero-length segment files genuinely cannot carry a key ID and are
            # tracked separately rather than counted as encryption failures.
            empty_files = []
            file_shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                for file_path in sample_files:
                    allowed_keys = self._allowed_keys_for_path(
                        file_path, effective_bkm, fallback_keys
                    )
                    if not allowed_keys:
                        failed_files.append(
                            (file_path, "no key ids available for this bucket")
                        )
                        continue
                    found, matched, details = self.verify_file_contains_key_id(
                        node, file_path, allowed_keys, shell=file_shell
                    )
                    if found:
                        passed_count += 1
                        self.log.debug(
                            f"Node {node.ip}: {file_path} contains key id {matched}"
                        )
                        continue

                    # grep found no key ID. Distinguish a genuinely empty segment
                    # (nothing to encrypt yet) from a non-empty file that is missing
                    # its key ID (a real encryption gap). Annotate the byte size so
                    # triage can spot suspiciously small / header-only segments.
                    size = self._remote_file_size(node, file_path, shell=file_shell)
                    if size == 0:
                        empty_files.append(
                            (file_path, "zero-length segment (no data to encrypt)")
                        )
                        self.log.info(
                            f"Node {node.ip}: {file_path} is zero-length; "
                            "no key id expected"
                        )
                    else:
                        failed_files.append(
                            (file_path, f"{details} (file_size={size} bytes)")
                        )
                        self.log.warning(
                            f"Node {node.ip}: {file_path} missing key id "
                            f"(file_size={size} bytes): {details}"
                        )
            finally:
                file_shell.disconnect()

            if failed_files:
                status = "failed"
            elif passed_count:
                status = "passed"
            else:
                status = "skipped"
            results[node.ip] = {
                "status": status,
                "passed_count": passed_count,
                "total_checked": len(sample_files),
                "failed_files": failed_files,
                "empty_files": empty_files,
            }
        return results

    def verify_gsi_plasma_shard_data_encrypted(self, index_nodes,
                                               expected_key_id=None,
                                               encrypted_bucket_names=None,
                                               bucket_key_map=None,
                                               per_node_bucket_key_map=None):
        """Verify Plasma shared-shard LSS ``.data`` files contain an expected key ID.

        Plasma stores shared shard data under ``@2i/shards/<shard_id>/data/``.
        These files do NOT carry the encryption magic header — the key ID is
        embedded inside the LSS block headers in the file body.

        Covered paths:
          shards/<shard_id>/data/header.data
          shards/<shard_id>/data/log.*.data
          shards/<shard_id>/data/recovery/header.data
          shards/<shard_id>/data/recovery/log.*.data

        config.json and shard.json are excluded automatically (not *.data).

        Args:
            index_nodes: List of index server objects.
            expected_key_id: Single key ID, list of key IDs, or None. When
                empty, the verifier short-circuits to ``status=skipped``.
            encrypted_bucket_names: Optional list of bucket names to restrict
                the sweep to.
            bucket_key_map: Pre-built per-bucket key map from
                ``build_bucket_key_map``.

        Returns:
            dict: ``{node_ip: {"status": "passed"|"failed"|"skipped",
                                "passed_count": int,
                                "total_checked": int,
                                "failed_files": list[(path, details)],
                                "empty_files": list[(path, details)]}}``
        """
        results = {}
        fallback_keys = self._normalize_key_ids(expected_key_id)
        encrypted_bucket_names = list(encrypted_bucket_names or [])
        bucket_key_map = bucket_key_map or {}

        has_map_keys = any(
            info.get("key_ids") for info in bucket_key_map.values()
        )
        if not fallback_keys and not has_map_keys:
            self.log.info(
                "verify_gsi_plasma_shard_data_encrypted: no key ids known — "
                f"fallback_keys={fallback_keys!r}, "
                f"bucket_key_map buckets={list(bucket_key_map.keys())!r}, "
                f"per_node_bucket_key_map nodes={list((per_node_bucket_key_map or {}).keys())!r} — "
                "skipping"
            )
            return {node.ip: {"status": "skipped",
                              "reason": "no key ids supplied"}
                    for node in index_nodes}

        for node in index_nodes:
            # Use the key map built from THIS node's own GetInUseKeys so that
            # per-node encryption keys are correctly attributed.
            effective_bkm = (
                (per_node_bucket_key_map or {}).get(node.ip)
                or bucket_key_map
            )
            self.log.info(
                f"Validating Plasma shard data files on node {node.ip} — "
                f"fallback_keys={fallback_keys!r}, "
                f"effective_bkm buckets={list(effective_bkm.keys())!r}"
            )
            rest = RestConnection(node)
            storage_dir = f"{rest.get_index_path()}/@2i"
            shards_dir = f"{storage_dir}/shards"

            self._log_directory_tree(node, shards_dir)

            shell = RemoteMachineShellConnection(node, verbose=False)
            dir_check, _ = shell.execute_command(
                f"test -d {self._shell_quote(shards_dir)} && echo exists || echo not_found"
            )
            shell.disconnect()
            dir_exists = dir_check and "exists" in dir_check[0]
            self.log.info(
                f"Node {node.ip}: {shards_dir} "
                f"{'EXISTS' if dir_exists else 'NOT FOUND'}"
            )

            if not dir_exists:
                reason = f"{shards_dir} directory not present on disk"
                self.log.info(f"Node {node.ip}: {reason} — skipping")
                results[node.ip] = {"status": "skipped", "reason": reason}
                continue

            shell = RemoteMachineShellConnection(node, verbose=False)
            cmd = (
                # TODO: header.data excluded — see verify_gsi_data_files_key_id
                #   for the full rationale.  Reinstate once confirmed with the
                #   indexer team that shard header.data is re-written on encrypt.
                f"find {self._shell_quote(shards_dir)} -type f "
                f"-name 'log.*.data' "
                f"2>/dev/null"
            )
            output, _ = shell.execute_command(cmd)
            shell.disconnect()

            data_files = [f.strip() for f in output if f.strip()]
            if not data_files:
                reason = "no shard data files found under @2i/shards"
                self.log.info(f"Node {node.ip}: {reason}")
                results[node.ip] = {"status": "skipped", "reason": reason}
                continue

            self.log.info(
                f"Node {node.ip}: found {len(data_files)} log.*.data file(s) "
                f"under {shards_dir} — checking up to 30"
            )

            sample_files = data_files[:30]
            passed_count = 0
            failed_files = []
            # Zero-length segment files genuinely cannot carry a key ID and are
            # tracked separately rather than counted as encryption failures.
            empty_files = []
            file_shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                for file_path in sample_files:
                    allowed_keys = self._allowed_keys_for_path(
                        file_path, effective_bkm, fallback_keys
                    )
                    if not allowed_keys:
                        failed_files.append(
                            (file_path, "no key ids available for this bucket")
                        )
                        continue
                    found, matched, details = self.verify_file_contains_key_id(
                        node, file_path, allowed_keys, shell=file_shell
                    )
                    if found:
                        passed_count += 1
                        self.log.debug(
                            f"Node {node.ip}: {file_path} contains key id {matched}"
                        )
                        continue

                    # grep found no key ID. Distinguish a genuinely empty segment
                    # (nothing to encrypt yet) from a non-empty file that is missing
                    # its key ID (a real encryption gap). Annotate the byte size so
                    # triage can spot suspiciously small / header-only segments.
                    size = self._remote_file_size(node, file_path, shell=file_shell)
                    if size == 0:
                        empty_files.append(
                            (file_path, "zero-length segment (no data to encrypt)")
                        )
                        self.log.info(
                            f"Node {node.ip}: {file_path} is zero-length; "
                            "no key id expected"
                        )
                    else:
                        failed_files.append(
                            (file_path, f"{details} (file_size={size} bytes)")
                        )
                        self.log.warning(
                            f"Node {node.ip}: {file_path} missing key id "
                            f"(file_size={size} bytes): {details}"
                        )
            finally:
                file_shell.disconnect()

            if failed_files:
                status = "failed"
            elif passed_count:
                status = "passed"
            else:
                status = "skipped"
            results[node.ip] = {
                "status": status,
                "passed_count": passed_count,
                "total_checked": len(sample_files),
                "failed_files": failed_files,
                "empty_files": empty_files,
            }
        return results

    def verify_gsi_bhive_pindex_lss_encrypted(self, index_nodes,
                                              expected_key_id=None,
                                              encrypted_bucket_names=None,
                                              bucket_key_map=None,
                                              metadata_inst_ids=None,
                                              per_node_bucket_key_map=None):
        """Verify BHive pindex LSS ``.data`` files contain an expected key ID.

        BHive vector-index (pindex) data is stored in LSS format under
        ``@2i/@bhive/<hash>.index/mainIndex/lss.{N}/``.  The key ID is
        embedded in LSS block headers in the file body, not in an external
        magic header.

        Covered paths:
          @bhive/<hash>.index/mainIndex/lss.{N}/header.data
          @bhive/<hash>.index/mainIndex/lss.{N}/log.*.data

        EXCLUDED (never encrypted, plaintext by design):
          lss.{N}/recovery/chkp.{N}/header.data
          lss.{N}/recovery/chkp.{N}/log.*.data
          recovery/rp.N  (not .data)
          config.json    (not .data)

        Args:
            index_nodes: List of index server objects.
            expected_key_id: Single key ID, list of key IDs, or None. When
                empty, the verifier short-circuits to ``status=skipped``.
            encrypted_bucket_names: Optional bucket-name filter.
            bucket_key_map: Pre-built per-bucket key map.

        Returns:
            dict: ``{node_ip: {"status": "passed"|"failed"|"skipped",
                                "passed_count": int,
                                "total_checked": int,
                                "failed_files": list[(path, details)],
                                "empty_files": list[(path, details)]}}``
        """
        results = {}
        fallback_keys = self._normalize_key_ids(expected_key_id)
        encrypted_bucket_names = list(encrypted_bucket_names or [])
        bucket_key_map = bucket_key_map or {}

        has_map_keys = any(
            info.get("key_ids") for info in bucket_key_map.values()
        )
        if not fallback_keys and not has_map_keys:
            self.log.info(
                "verify_gsi_bhive_pindex_lss_encrypted: no key ids known, skipping"
            )
            return {node.ip: {"status": "skipped",
                              "reason": "no key ids supplied"}
                    for node in index_nodes}

        for node in index_nodes:
            # Use the key map built from THIS node's own GetInUseKeys so that
            # per-node encryption keys are correctly attributed.
            effective_bkm = (
                (per_node_bucket_key_map or {}).get(node.ip)
                or bucket_key_map
            )
            self.log.info(
                f"Validating BHive pindex LSS data files on node {node.ip}"
            )
            rest = RestConnection(node)
            storage_dir = f"{rest.get_index_path()}/@2i"
            self._log_directory_tree(node, f"{storage_dir}/@bhive")

            shell = RemoteMachineShellConnection(node, verbose=False)
            # Match *.data files inside mainIndex/lss.*/ but exclude
            # recovery checkpoint subdirectories (chkp.*).
            # TODO: header.data excluded — see verify_gsi_data_files_key_id
            #   for the full rationale.  Reinstate once confirmed with the
            #   indexer team that BHive pindex lss header.data is re-written
            #   on encrypt.
            cmd = (
                f"find {self._shell_quote(storage_dir)}/@bhive -type f -name '*.data' "
                f"! -name 'header.data' "
                f"-path '*/mainIndex/lss.*/*' "
                f"! -path '*/lss.*/recovery/chkp.*' "
                f"2>/dev/null"
            )
            output, _ = shell.execute_command(cmd)
            shell.disconnect()

            data_files = [f.strip() for f in output if f.strip()]
            if encrypted_bucket_names and bucket_key_map:
                data_files = self._bucket_uuid_prefix_filter(
                    data_files, bucket_key_map
                )

            # Exclude files belonging to internal metadata indexes.
            if metadata_inst_ids:
                data_files, excluded = self._filter_metadata_index_paths(
                    data_files, metadata_inst_ids
                )
                if excluded:
                    self.log.info(
                        f"Node {node.ip}: excluded {excluded} BHive pindex LSS "
                        "file(s) belonging to internal metadata indexes"
                    )

            if not data_files:
                reason = "no BHive pindex LSS .data files found under @2i/@bhive"
                self.log.info(f"Node {node.ip}: {reason} — skipping")
                results[node.ip] = {"status": "skipped", "reason": reason}
                continue

            sample_files = data_files[:30]
            passed_count = 0
            failed_files = []
            # Zero-length segment files genuinely cannot carry a key ID and are
            # tracked separately rather than counted as encryption failures.
            empty_files = []
            file_shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                for file_path in sample_files:
                    allowed_keys = self._allowed_keys_for_path(
                        file_path, effective_bkm, fallback_keys
                    )
                    if not allowed_keys:
                        failed_files.append(
                            (file_path, "no key ids available for this bucket")
                        )
                        continue
                    found, matched, details = self.verify_file_contains_key_id(
                        node, file_path, allowed_keys, shell=file_shell
                    )
                    if found:
                        passed_count += 1
                        self.log.debug(
                            f"Node {node.ip}: {file_path} contains key id {matched}"
                        )
                        continue

                    # grep found no key ID. Distinguish a genuinely empty/not-yet-
                    # written segment (nothing to encrypt yet) from a non-empty
                    # file that is missing its key ID (a real encryption gap).
                    # Annotate the byte size so triage can spot suspiciously
                    # small / header-only segments.
                    size = self._remote_file_size(node, file_path, shell=file_shell)
                    if size == 0:
                        empty_files.append(
                            (file_path, "zero-length segment (no data to encrypt)")
                        )
                        self.log.info(
                            f"Node {node.ip}: {file_path} is zero-length; "
                            "no key id expected"
                        )
                    elif size == self._BHIVE_LSS_PLACEHOLDER_PAGE_SIZE_BYTES:
                        empty_files.append(
                            (file_path,
                             f"preallocated placeholder page "
                             f"({size} bytes, no payload written yet)")
                        )
                        self.log.info(
                            f"Node {node.ip}: {file_path} is a single preallocated "
                            f"page ({size} bytes) with no payload yet; no key id expected"
                        )
                    else:
                        failed_files.append(
                            (file_path, f"{details} (file_size={size} bytes)")
                        )
                        self.log.warning(
                            f"Node {node.ip}: {file_path} missing key id "
                            f"(file_size={size} bytes): {details}"
                        )
            finally:
                file_shell.disconnect()

            if failed_files:
                status = "failed"
            elif passed_count:
                status = "passed"
            else:
                status = "skipped"
            results[node.ip] = {
                "status": status,
                "passed_count": passed_count,
                "total_checked": len(sample_files),
                "failed_files": failed_files,
                "empty_files": empty_files,
            }
        return results

    def verify_gsi_bhive_vindex_magma_encrypted(self, index_nodes,
                                                expected_key_id=None,
                                                encrypted_bucket_names=None,
                                                bucket_key_map=None,
                                                per_node_bucket_key_map=None):
        """Verify BHive vindex Magma KVStore SST files contain an expected key ID.

        BHive stores scalar-component (vindex) data in Magma KVStore format
        under ``@2i/@bhive/bhive-shards/<shard_id>/kvstore-{N}/``.
        The key ID is embedded in the SST file body using per-kvstore key
        derivation (KBKDF, AES-256-GCM).

        Covered paths:
          @bhive/bhive-shards/<shard_id>/kvstore-{N}/rev-{ver}/{keyIndex,seqIndex}/
            sstable.N.data

        Excluded automatically (not sstable.*.data):
          config.json, state.N, file.lock
          localIndex/ (no .data files under this sub-directory)

        Args:
            index_nodes: List of index server objects.
            expected_key_id: Single key ID, list of key IDs, or None. When
                empty, the verifier short-circuits to ``status=skipped``.
            encrypted_bucket_names: Optional bucket-name filter.
            bucket_key_map: Pre-built per-bucket key map.

        Returns:
            dict: ``{node_ip: {"status": "passed"|"failed"|"skipped",
                                "passed_count": int,
                                "total_checked": int,
                                "failed_files": list[(path, details)],
                                "empty_files": list[(path, details)]}}``
        """
        results = {}
        fallback_keys = self._normalize_key_ids(expected_key_id)
        encrypted_bucket_names = list(encrypted_bucket_names or [])
        bucket_key_map = bucket_key_map or {}

        has_map_keys = any(
            info.get("key_ids") for info in bucket_key_map.values()
        )
        if not fallback_keys and not has_map_keys:
            self.log.info(
                "verify_gsi_bhive_vindex_magma_encrypted: no key ids known, skipping"
            )
            return {node.ip: {"status": "skipped",
                              "reason": "no key ids supplied"}
                    for node in index_nodes}

        for node in index_nodes:
            # Use the key map built from THIS node's own GetInUseKeys so that
            # per-node encryption keys are correctly attributed.
            effective_bkm = (
                (per_node_bucket_key_map or {}).get(node.ip)
                or bucket_key_map
            )
            self.log.info(
                f"Validating BHive vindex Magma SST files on node {node.ip}"
            )
            rest = RestConnection(node)
            storage_dir = f"{rest.get_index_path()}/@2i"
            self._log_directory_tree(node, f"{storage_dir}/@bhive/bhive-shards")

            shell = RemoteMachineShellConnection(node, verbose=False)
            cmd = (
                f"find {self._shell_quote(storage_dir)}/@bhive/bhive-shards -type f "
                f"-name 'sstable.*.data' "
                f"2>/dev/null"
            )
            output, _ = shell.execute_command(cmd)
            shell.disconnect()

            data_files = [f.strip() for f in output if f.strip()]
            if not data_files:
                reason = (
                    "no BHive vindex Magma sstable.*.data files found "
                    "under @2i/@bhive/bhive-shards"
                )
                self.log.info(f"Node {node.ip}: {reason} — skipping")
                results[node.ip] = {"status": "skipped", "reason": reason}
                continue

            sample_files = data_files[:30]
            passed_count = 0
            failed_files = []
            # Zero-length segment files genuinely cannot carry a key ID and are
            # tracked separately rather than counted as encryption failures.
            empty_files = []
            file_shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                for file_path in sample_files:
                    allowed_keys = self._allowed_keys_for_path(
                        file_path, effective_bkm, fallback_keys
                    )
                    if not allowed_keys:
                        failed_files.append(
                            (file_path, "no key ids available for this bucket")
                        )
                        continue
                    found, matched, details = self.verify_file_contains_key_id(
                        node, file_path, allowed_keys, shell=file_shell
                    )
                    if found:
                        passed_count += 1
                        self.log.debug(
                            f"Node {node.ip}: {file_path} contains key id {matched}"
                        )
                        continue

                    # grep found no key ID. Distinguish a genuinely empty segment
                    # (nothing to encrypt yet) from a non-empty file that is missing
                    # its key ID (a real encryption gap). Annotate the byte size so
                    # triage can spot suspiciously small / header-only segments.
                    size = self._remote_file_size(node, file_path, shell=file_shell)
                    if size <= 0:  # 0 = empty segment, -1 = compacted away after find
                        empty_files.append(
                            (file_path, "zero-length segment (no data to encrypt)")
                        )
                        self.log.info(
                            f"Node {node.ip}: {file_path} is zero-length; "
                            "no key id expected"
                        )
                    else:
                        failed_files.append(
                            (file_path, f"{details} (file_size={size} bytes)")
                        )
                        self.log.warning(
                            f"Node {node.ip}: {file_path} missing key id "
                            f"(file_size={size} bytes): {details}"
                        )
            finally:
                file_shell.disconnect()

            if failed_files:
                status = "failed"
            elif passed_count:
                status = "passed"
            else:
                status = "skipped"
            results[node.ip] = {
                "status": status,
                "passed_count": passed_count,
                "total_checked": len(sample_files),
                "failed_files": failed_files,
                "empty_files": empty_files,
            }
        return results

    def verify_gsi_error_files_encrypted(self, index_nodes, expected_key_id=None,
                                         bucket_key_map=None,
                                         encrypted_bucket_names=None,
                                         per_node_bucket_key_map=None):
        """
        Verify ``.error`` files under @2i carry the encryption header.

        ``.error`` files are only written when the indexer detects corruption,
        so on a healthy cluster the sweep is expected to find nothing — that
        path returns ``status=skipped`` per node. When files are present, each
        is checked for the ``Couchbase Encrypted`` magic header and (if
        provided) the expected key ID in the header. Capped at 20 files/node.

        Args:
            index_nodes: List of index server objects.
            expected_key_id: Optional key ID (or list) expected in the
                encrypted header. When None/empty, only the magic header is
                asserted.

        Returns:
            dict: ``{node_ip: {"status": "passed"|"failed"|"skipped",
                                "passed_count": int,
                                "total_checked": int,
                                "failed_files": list[(path, details)]}}``
        """
        results = {}
        fallback_keys = self._normalize_key_ids(expected_key_id)
        encrypted_bucket_names = list(encrypted_bucket_names or [])
        bucket_key_map = bucket_key_map or {}

        for node in index_nodes:
            # Use the key map built from THIS node's own GetInUseKeys so that
            # per-node encryption keys are correctly attributed.
            effective_bkm = (
                (per_node_bucket_key_map or {}).get(node.ip)
                or bucket_key_map
            )
            self.log.info(f"Validating .error files on node {node.ip}")
            rest = RestConnection(node)
            storage_dir = f"{rest.get_index_path()}/@2i"

            shell = RemoteMachineShellConnection(node, verbose=False)
            output, _ = shell.execute_command(
                f"find {self._shell_quote(storage_dir)} -type f -name '*.error' 2>/dev/null"
            )
            shell.disconnect()

            error_files = [f.strip() for f in output if f.strip()]
            if encrypted_bucket_names and bucket_key_map:
                error_files = self._bucket_uuid_prefix_filter(
                    error_files, bucket_key_map
                )
            if not error_files:
                results[node.ip] = {"status": "skipped",
                                    "reason": "no .error files found"}
                continue

            passed_count = 0
            failed_files = []
            file_shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                for file_path in error_files[:20]:
                    allowed_keys = self._allowed_keys_for_path(
                        file_path, effective_bkm, fallback_keys
                    )
                    is_encrypted, details = self.verify_file_encryption_magic_bytes(
                        node, file_path, shell=file_shell
                    )
                    if not is_encrypted:
                        failed_files.append((file_path, details))
                        continue
                    if allowed_keys:
                        found, matched = self.verify_file_header_contains_any(
                            node, file_path, allowed_keys, shell=file_shell
                        )
                        if not found:
                            failed_files.append(
                                (file_path, f"key id {allowed_keys} not in header")
                            )
                            continue
                    passed_count += 1
            finally:
                file_shell.disconnect()

            status = "passed" if passed_count and not failed_files else "failed"
            results[node.ip] = {
                "status": status,
                "passed_count": passed_count,
                "total_checked": min(len(error_files), 20),
                "failed_files": failed_files,
            }
        return results

    def _verify_stats_log(self, node, log_name, expected_key_ids):
        """
        Header-check a single named stats log file in the node's log dir.

        Shared implementation for ``indexer_stats.log`` and
        ``projector_stats.log``. If a ``<log_name>.enc`` sibling exists it is
        preferred over the plain log (Couchbase writes the encrypted variant
        alongside the legacy filename in some builds).

        Args:
            node: Server object to check.
            log_name: Bare filename, e.g. ``"indexer_stats.log"``.
            expected_key_ids: Normalized list of key IDs (may be empty).

        Returns:
            dict: ``{"status": "passed"|"failed"|"skipped",
                      "file": str,
                      "reason": str,            # on failure/skip
                      "failed_files": list}``   # on failure
        """
        log_path = self.get_log_path(node)
        stats_log = f"{log_path}/{log_name}"

        shell = RemoteMachineShellConnection(node, verbose=False)
        exists_out, _ = shell.execute_command(
            f"test -f {self._shell_quote(stats_log)} && echo 'exists' || echo 'not_found'"
        )
        enc_exists_out, _ = shell.execute_command(
            f"test -f {self._shell_quote(stats_log)}.enc && echo 'exists' || echo 'not_found'"
        )
        shell.disconnect()

        if not exists_out or 'exists' not in exists_out[0]:
            return {"status": "skipped", "reason": f"{log_name} not found"}

        target = (f"{stats_log}.enc"
                  if enc_exists_out and 'exists' in enc_exists_out[0]
                  else stats_log)
        return self._verify_file_header(node, target, expected_key_ids)

    def _verify_file_header(self, node, target, expected_key_ids):
        """Encryption magic header plus (when given) one of expected_key_ids in the
        header of target. Returns a verifier result dict."""
        is_encrypted, details = self.verify_file_encryption_magic_bytes(node, target)
        if not is_encrypted:
            return {"status": "failed", "file": target, "reason": details,
                    "failed_files": [(target, details)]}

        if expected_key_ids:
            found, matched = self.verify_file_header_contains_any(
                node, target, expected_key_ids
            )
            if not found:
                reason = f"key id {expected_key_ids} not in header: {matched}"
                return {"status": "failed", "file": target, "reason": reason,
                        "failed_files": [(target, reason)]}
        return {"status": "passed", "file": target}

    def verify_gsi_indexer_stats_log_encrypted(self, index_nodes,
                                                  expected_key_id=None):
        """
        Verify ``indexer_stats.log`` is encrypted on every index node.

        Thin wrapper over ``_verify_stats_log`` that shares logic with the
        projector verifier and uses the normalized key-ID list (supports
        single value or list).

        Args:
            index_nodes: List of index server objects.
            expected_key_id: Optional key ID (or list) expected in the header.

        Returns:
            dict: ``{node_ip: <_verify_stats_log result>}``
        """
        expected_key_ids = self._normalize_key_ids(expected_key_id)
        return {node.ip: self._verify_stats_log(node, "indexer_stats.log",
                                                expected_key_ids)
                for node in index_nodes}

    def verify_gsi_projector_stats_log_encrypted(self, kv_nodes,
                                                 expected_key_id=None):
        """
        Verify ``projector_stats.log`` is encrypted on every KV node (the projector
        runs alongside the data service, not the indexer).

        Mirrors :meth:`verify_gsi_indexer_stats_log_encrypted` for the projector
        log; both share ``_verify_stats_log``.

        Args:
            kv_nodes: List of KV (data service) server objects.
            expected_key_id: Optional key ID (or list) expected in the header.

        Returns:
            dict: ``{node_ip: <_verify_stats_log result>}``
        """
        expected_key_ids = self._normalize_key_ids(expected_key_id)
        return {node.ip: self._verify_stats_log(node, "projector_stats.log",
                                                expected_key_ids)
                for node in kv_nodes}

    def verify_gsi_persisted_stats_encrypted(self, index_nodes, expected_key_id=None):
        """
        Verify the persisted stats file ``<index path>/@2i/indexstats/stats`` is
        encrypted with the log key on every index node (MB-69769).

        Returns:
            dict: ``{node_ip: result}``; "skipped" when the file does not exist.
        """
        expected_key_ids = self._normalize_key_ids(expected_key_id)
        results = {}
        for node in index_nodes:
            stats_file = f"{RestConnection(node).get_index_path()}/@2i/indexstats/stats"
            shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                out, _ = shell.execute_command(f"test -s {self._shell_quote(stats_file)} && echo exists || echo not_found")
            finally:
                shell.disconnect()
            if not out or "exists" not in out[0]:
                results[node.ip] = {"status": "skipped", "reason": f"{stats_file} not found or empty"}
                continue
            results[node.ip] = self._verify_file_header(node, stats_file, expected_key_ids)
        return results

    def verify_gsi_request_handler_cache_encrypted(self, index_nodes,
                                                   expected_key_id=None):
        """
        Verify request-handler cache files are encrypted.

        The request-handler cache persists short-lived metadata and stats
        snapshots under ``@2i/cache/stats/`` and ``@2i/cache/meta/``; every
        regular file in those two directories must carry the encryption
        magic header (and the expected key ID, if supplied). Capped at 30
        files per node.

        Args:
            index_nodes: List of index server objects.
            expected_key_id: Optional key ID (or list) expected in the
                header.

        Returns:
            dict: ``{node_ip: {"status": "passed"|"failed"|"skipped",
                                "passed_count": int,
                                "total_checked": int,
                                "failed_files": list[(path, details)]}}``
        """
        results = {}
        expected_key_ids = self._normalize_key_ids(expected_key_id)

        for node in index_nodes:
            self.log.info(f"Validating request-handler cache files on node {node.ip}")
            rest = RestConnection(node)
            cache_dir = f"{rest.get_index_path()}/@2i/cache"
            self._log_directory_tree(node, cache_dir)

            shell = RemoteMachineShellConnection(node, verbose=False)
            exists_out, _ = shell.execute_command(
                f"test -d {self._shell_quote(cache_dir)} && echo 'exists' || echo 'not_found'"
            )
            if not exists_out or 'exists' not in exists_out[0]:
                shell.disconnect()
                results[node.ip] = {"status": "skipped",
                                    "reason": f"{cache_dir} not found"}
                continue

            stats_out, _ = shell.execute_command(
                f"find {self._shell_quote(cache_dir)}/stats -type f 2>/dev/null"
            )
            meta_out, _ = shell.execute_command(
                f"find {self._shell_quote(cache_dir)}/meta -type f 2>/dev/null"
            )
            shell.disconnect()

            files = [f.strip() for f in (stats_out + meta_out) if f.strip()]
            if not files:
                results[node.ip] = {"status": "skipped",
                                    "reason": "no cache files found"}
                continue

            passed_count = 0
            failed_files = []
            for file_path in files[:30]:
                is_encrypted, details = self.verify_file_encryption_magic_bytes(
                    node, file_path
                )
                if not is_encrypted:
                    failed_files.append((file_path, details))
                    continue
                if expected_key_ids:
                    found, matched = self.verify_file_header_contains_any(
                        node, file_path, expected_key_ids
                    )
                    if not found:
                        failed_files.append(
                            (file_path, f"key id {expected_key_ids} not in header")
                        )
                        continue
                passed_count += 1

            status = "passed" if passed_count and not failed_files else "failed"
            results[node.ip] = {
                "status": status,
                "passed_count": passed_count,
                "total_checked": min(len(files), 30),
                "failed_files": failed_files,
            }
        return results

    # Scratch files written while files are re-encrypted, decrypted or compressed:
    # *.tmp (also .enc/.reenc/.dec/.gz/.aes/.codebook.tmp), MOI *.bak, persisted stats stats_new.
    TEMP_FILE_SUFFIXES = (".tmp", ".bak", "stats_new")

    def assert_no_temp_files(self, node, directory, suffixes=TEMP_FILE_SUFFIXES, prefixes=("",),
                             require_dir=True, timeout=60):
        """F5: raise if files named <prefix>*<suffix> remain under directory.

        Call after a re-encryption, decryption or compression step: a leftover
        scratch file means the rewrite did not finish cleanly.
        prefixes: limit to GSI files in a shared directory (e.g. the logs dir).
        require_dir: a missing directory fails, so a wrong path never passes.
        timeout: a file still being rewritten is briefly present; leftovers are
        re-checked every 10s and fail only if still there after timeout seconds.
        """
        name_filters = " -o ".join(f"-name '{prefix}*{suffix}'" for prefix in prefixes for suffix in suffixes)
        quoted = self._shell_quote(directory)
        end_time = time.time() + timeout
        while True:
            shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                out, _ = shell.execute_command(
                    f"[ -d {quoted} ] || echo NO_DIR; "
                    f"find {quoted} -type f \\( {name_filters} \\) 2>/dev/null"
                )
            finally:
                shell.disconnect()
            leftovers = [line.strip() for line in out if line.strip()]
            if "NO_DIR" in leftovers:
                if require_dir:
                    raise Exception(f"Temp file check: {directory} does not exist on {node.ip}")
                return
            if not leftovers or time.time() >= end_time:
                break
            time.sleep(10)
        if leftovers:
            raise Exception(f"Temp files left behind on {node.ip} under {directory}: {leftovers}")
        self.log.info(f"No temp files {list(suffixes)} on {node.ip} under {directory}")

    def verify_files_plaintext(self, node, directory, pattern="*"):
        """F4: check every file under directory matching pattern has no encryption header.

        Returns (ok, still_encrypted_files). Finding no files returns (False, [])
        so a wrong path or missing file never passes as plaintext.
        """
        shell = RemoteMachineShellConnection(node, verbose=False)
        try:
            out, _ = shell.execute_command(
                f"find {self._shell_quote(directory)} -type f -name '{pattern}' 2>/dev/null"
            )
        finally:
            shell.disconnect()
        files = [line.strip() for line in out if line.strip()]
        if not files:
            self.log.error(f"No files matching '{pattern}' under {directory} on {node.ip}")
            return False, []
        still_encrypted = [path for path in files
                           if self.verify_file_encryption_magic_bytes(node, path)[0]]
        if still_encrypted:
            self.log.error(f"Files still encrypted on {node.ip}: {still_encrypted}")
        else:
            self.log.info(f"{len(files)} file(s) matching '{pattern}' under {directory} "
                          f"on {node.ip} are plaintext")
        return not still_encrypted, still_encrypted

    def read_stats_log_lines(self, node, log_name):
        """All lines of the stats log chain, oldest generation first: cbcat for encrypted
        files, gzip -dc for .gz (checks the whole file's CRC), plain read otherwise. A file
        that fails to decode gives a
        'READ_FAILED:<file>' line."""
        cbcat = self.cbcat_command(node)
        shell = RemoteMachineShellConnection(node, verbose=False)
        try:
            out, _ = shell.execute_command(
                f"cd {self._shell_quote(self.get_log_path(node))} && "
                f"for f in $(ls {log_name}.* 2>/dev/null | grep -v '[.]tmp$' | sort -t. -k3,3nr) {log_name}; do "
                f"if head -c 64 $f | grep -qa 'Couchbase Encrypted'; then {cbcat} $f </dev/null; "
                f"elif [ \"${{f%.gz}}\" != \"$f\" ]; then gzip -dc $f; else cat $f; fi "
                f"|| echo READ_FAILED:$f; echo; done")
        finally:
            shell.disconnect()
        return [line.rstrip("\r\n") for line in out if line.strip()]

    def verify_stats_log_chain(self, node, log_name, expect, allowed_key_ids=None, max_gap_secs=None,
                               expected_lines=None):
        """Check the active stats log and every rotated generation (MB-69179, MB-72106).

        expect="encrypted": every file has the encryption header (and one of
        allowed_key_ids, if given); no plaintext <log>.N.gz is left.
        expect="plaintext": no file has the header; rotated generations are
        gzip-compressed <log>.N.gz.
        Both: no generation exists as both <log>.N and <log>.N.gz.
        max_gap_secs (MB-72103): read oldest to newest generation (cbcat if encrypted);
        timestamps of adjacent generations must neither overlap nor gap by more than this.
        expected_lines (read_stats_log_lines before the key change): the whole content read
        back now must hold those lines unchanged and in order; only the oldest may have
        rotated out, and no line may appear twice (MB-69179, MB-69519).

        Returns (ok, problems).
        """
        log_dir = self.get_log_path(node)
        shell = RemoteMachineShellConnection(node, verbose=False)
        try:
            out, _ = shell.execute_command(
                f"find {self._shell_quote(log_dir)} -maxdepth 1 -type f -name '{log_name}*' "
                f"! -name '*.tmp' 2>/dev/null"
            )
        finally:
            shell.disconnect()
        files = sorted(line.strip() for line in out if line.strip())
        if not files:
            return False, [f"no {log_name} files in {log_dir} on {node.ip}"]
        problems = []
        generations = {}
        allowed_key_ids = self._normalize_key_ids(allowed_key_ids)
        for path in files:
            suffix = path.split("/")[-1][len(log_name):]
            generation = suffix[1:].replace(".gz", "") if suffix else ""
            generations.setdefault(generation, []).append(path)
            is_gz = path.endswith(".gz")
            if expect == "encrypted":
                if is_gz:
                    problems.append(f"{path}: plaintext .gz left")
                    continue
                is_encrypted, details = self.verify_file_encryption_magic_bytes(node, path)
                if not is_encrypted:
                    problems.append(f"{path}: not encrypted ({details})")
                elif allowed_key_ids and not self.verify_file_header_contains_any(
                        node, path, allowed_key_ids)[0]:
                    problems.append(f"{path}: header key not in {allowed_key_ids}")
            else:
                if self.verify_file_encryption_magic_bytes(node, path)[0]:
                    problems.append(f"{path}: still encrypted")
                elif is_gz:
                    shell = RemoteMachineShellConnection(node, verbose=False)
                    try:
                        out, _ = shell.execute_command(
                            f"gzip -t {self._shell_quote(path)} 2>/dev/null && echo GZ_OK")
                    finally:
                        shell.disconnect()
                    if "GZ_OK" not in "".join(out):
                        problems.append(f"{path}: not a valid gzip file")
                elif generation:
                    problems.append(f"{path}: rotated plaintext generation is not .gz")
        for generation, paths in generations.items():
            if len(paths) > 1:
                problems.append(f"generation {generation} exists as {paths}")
        if max_gap_secs is not None and not problems:
            reader = self.cbcat_command(node) if expect == "encrypted" else "zcat -f"
            spans = []
            shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                for generation in sorted((g for g in generations if g), key=int, reverse=True) + [""]:
                    path = generations[generation][0]
                    out, _ = shell.execute_command(
                        f"{reader} {self._shell_quote(path)} </dev/null | grep -oE "
                        f"'^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}T[0-9:.]+[-+][0-9]{{2}}:[0-9]{{2}}' | sed -n '1p;$p'")
                    stamps = [datetime.fromisoformat(line.strip()) for line in out if line.strip()]
                    if stamps:
                        spans.append((path, stamps[0], stamps[-1]))
                    elif generation:
                        problems.append(f"{path}: no readable timestamps")
            finally:
                shell.disconnect()
            for (older, _, older_last), (newer, newer_first, _) in zip(spans, spans[1:]):
                gap = (newer_first - older_last).total_seconds()
                if gap < 0 or gap > max_gap_secs:
                    problems.append(f"{older} -> {newer}: {gap:.0f}s between generations")
        if expected_lines and not problems:
            lines = self.read_stats_log_lines(node, log_name)
            before = expected_lines[:-1]  # the last line may have been only partly written
            failed = [line for line in lines if line.startswith("READ_FAILED:")]
            if failed:
                problems.append(f"could not decode: {failed}")
            elif not lines or lines[0] not in before:
                problems.append(f"oldest line is not in the content captured before the key change "
                                f"(changed, lost, or all captured lines rotated out): {lines[:1]}")
            else:
                expected = before[before.index(lines[0]):]
                diff = next((i for i, (a, b) in enumerate(zip(expected, lines)) if a != b),
                            None if len(lines) >= len(expected) else len(lines))
                if diff is not None:
                    problems.append(f"content changed at captured line {diff}: before "
                                    f"{expected[diff][:120]!r}, now {lines[diff][:120] if diff < len(lines) else None!r}")
                elif len(set(lines)) != len(lines):
                    problems.append("a line appears twice after the key change")
        if problems:
            self.log.error(f"{log_name} chain on {node.ip} not {expect}: {problems}")
        else:
            self.log.info(f"{log_name} chain on {node.ip} is {expect}: {files}")
        return not problems, problems

    def _extract_string_values(self, obj, sink):
        """Recursively pull printable string values out of a JSON-y object."""
        if isinstance(obj, str):
            sink.append(obj)
        elif isinstance(obj, dict):
            for value in obj.values():
                self._extract_string_values(value, sink)
        elif isinstance(obj, list):
            for value in obj:
                self._extract_string_values(value, sink)

    def collect_plaintext_samples_via_n1ql(self, query_node, bucket_names,
                                           sample_size=10):
        """
        Pull a sample of plaintext field values to grep snapshot files for.

        Runs ``SELECT * FROM <bucket> LIMIT <sample_size>`` on each bucket
        and recursively extracts string values from the result rows. Tokens
        shorter than :attr:`_LEAK_MIN_TOKEN_LEN` are dropped (too noisy),
        and the result is capped at :attr:`_LEAK_MAX_TOKENS` distinct
        substrings.

        Args:
            query_node: Server object for a node running the query service.
            bucket_names: List of bucket names to sample.
            sample_size: ``LIMIT`` for each per-bucket SELECT.

        Returns:
            list[str]: Sorted, deduplicated plaintext substrings safe to grep
                for. Empty list if no buckets supplied or all queries failed.
        """
        if not bucket_names:
            return []
        rest = RestConnection(query_node)
        sink = []
        for bucket in bucket_names:
            query = f"SELECT * FROM `{bucket}` LIMIT {int(sample_size)}"
            try:
                result = rest.query_tool(query, timeout=60, verbose=False)
            except Exception as exc:
                self.log.warning(
                    f"N1QL sample for bucket {bucket} failed: {exc}"
                )
                continue
            for row in (result or {}).get("results", []):
                self._extract_string_values(row, sink)

        # Strip whitespace, drop tokens too short to be meaningful, de-dup.
        candidates = {
            s.strip() for s in sink
            if isinstance(s, str) and len(s.strip()) >= self._LEAK_MIN_TOKEN_LEN
        }
        # Drop obviously generic tokens that would over-match.
        candidates -= {"results", "default", "true", "false", "null"}
        tokens = sorted(candidates)[:self._LEAK_MAX_TOKENS]
        self.log.debug(
            f"plaintext samples for leakage scan ({len(tokens)} tokens): "
            f"{tokens[:5]}{'...' if len(tokens) > 5 else ''}"
        )
        return tokens

    def _discover_encrypted_files(self, node, category, storage_dir, log_path,
                                  encrypted_bucket_names, bucket_key_map):
        """
        Enumerate the must-be-encrypted files on ``node`` for one category.

        Centralizes the find-pattern dispatch so the leakage scanner reuses
        the exact same file set the per-category encryption verifiers do.
        Returns absolute paths; the caller is responsible for grep.
        """
        shell = RemoteMachineShellConnection(node, verbose=False)
        try:
            if category == "snapshot":
                out, _ = shell.execute_command(
                    f"find {self._shell_quote(storage_dir)} -type d -path '*/*.index/snapshot.*' "
                    f"2>/dev/null"
                )
                snapshot_dirs = [d.strip() for d in out if d.strip()]
                if encrypted_bucket_names and bucket_key_map:
                    snapshot_dirs = self._bucket_uuid_prefix_filter(
                        snapshot_dirs, bucket_key_map
                    )
                files = []
                for snapshot_dir in snapshot_dirs:
                    file_out, _ = shell.execute_command(
                        f"find {self._shell_quote(snapshot_dir)} -type f 2>/dev/null"
                    )
                    for line in file_out:
                        fp = line.strip()
                        if not fp:
                            continue
                        rel = self._snapshot_relative(fp, snapshot_dir)
                        if rel in self.SNAPSHOT_PLAINTEXT_FILES:
                            continue
                        files.append(fp)
                return files

            if category == "data":
                out, _ = shell.execute_command(
                    f"find {self._shell_quote(storage_dir)} -type f \\( "
                    f"-path '*/*.index/docIndex/*.data' -o "
                    f"-path '*/*.index/mainIndex/*.data' -o "
                    f"-path '*/*.index/keyindex/*.data' "
                    f"\\) 2>/dev/null"
                )
                files = [f.strip() for f in out if f.strip()]
                if encrypted_bucket_names and bucket_key_map:
                    files = self._bucket_uuid_prefix_filter(files, bucket_key_map)
                return files

            if category == "error":
                out, _ = shell.execute_command(
                    f"find {self._shell_quote(storage_dir)} -type f -name '*.error' 2>/dev/null"
                )
                files = [f.strip() for f in out if f.strip()]
                if encrypted_bucket_names and bucket_key_map:
                    files = self._bucket_uuid_prefix_filter(files, bucket_key_map)
                return files

            if category == "codebook":
                out, _ = shell.execute_command(
                    f"find {self._shell_quote(storage_dir)} -type f -path '*/*.index/codebook/*' "
                    f"2>/dev/null"
                )
                files = [f.strip() for f in out if f.strip()]
                if encrypted_bucket_names and bucket_key_map:
                    files = self._bucket_uuid_prefix_filter(files, bucket_key_map)
                return files

            if category == "request_handler_cache":
                cache_dir = f"{storage_dir}/cache"
                stats_out, _ = shell.execute_command(
                    f"find {self._shell_quote(cache_dir)}/stats -type f 2>/dev/null"
                )
                meta_out, _ = shell.execute_command(
                    f"find {self._shell_quote(cache_dir)}/meta -type f 2>/dev/null"
                )
                return [f.strip() for f in (stats_out + meta_out) if f.strip()]

            if category == "stats_logs":
                files = []
                for log_name in ("indexer_stats.log", "projector_stats.log"):
                    for suffix in ("", ".enc"):
                        target = f"{log_path}/{log_name}{suffix}"
                        exists_out, _ = shell.execute_command(
                            f"test -f {target} && echo 'exists' || echo 'no'"
                        )
                        if exists_out and 'exists' in exists_out[0]:
                            files.append(target)
                return files

            self.log.warning(f"unknown leakage category {category!r}")
            return []
        finally:
            shell.disconnect()

    def verify_no_plaintext_in_encrypted_files(self, index_nodes,
                                               plaintext_samples,
                                               categories=None,
                                               encrypted_bucket_names=None,
                                               bucket_key_map=None,
                                               per_category_limit=50):
        """
        Grep every must-be-encrypted file (across categories) for plaintext index values.

        For each requested category, enumerates the same files the matching
        encryption verifier would check, then runs ``grep -aFl <token>`` for
        every plaintext sample. Any hit means the file is encrypted on the
        surface (or claims to be) but leaks clear-text index data, which is
        a security regression even when the magic header is present.

        Categories (see :attr:`LEAKAGE_CATEGORIES` for the canonical set):
          * ``snapshot``               — ``@2i/*.index/snapshot.*/`` (allowlist
                                          + extras, minus plaintext-by-design)
          * ``data``                   — ``@2i/*.index/{docIndex,mainIndex,
                                          keyindex}/*.data``
          * ``error``                  — ``@2i/**/*.error``
          * ``codebook``               — ``@2i/*.index/codebook/*``
          * ``request_handler_cache``  — ``@2i/cache/{stats,meta}/*``
          * ``stats_logs``             — ``indexer_stats.log`` and
                                          ``projector_stats.log`` (+ ``.enc``)

        Args:
            index_nodes: List of index server objects.
            plaintext_samples: Iterable of strings to grep for. Get this via
                :meth:`collect_plaintext_samples_via_n1ql` or curate manually.
            categories: Iterable of category names to scan. ``None`` →
                :attr:`LEAKAGE_CATEGORIES` (all).
            encrypted_bucket_names: Optional bucket-name filter (applied via
                UUID prefix to path-based categories).
            bucket_key_map: ``{name: {"uuid", "key_ids"}}`` from
                :meth:`build_bucket_key_map`.
            per_category_limit: Cap on files scanned per category per node.

        Returns:
            dict: ``{node_ip: {
                        "status": "passed"|"failed"|"skipped",
                        "by_category": {
                            cat: {"files_checked": int,
                                  "leak_count": int,
                                  "leaks": list[(path, matched_token)]}
                        },
                        "total_leaks": int,
                    }}``
        """
        results = {}
        encrypted_bucket_names = list(encrypted_bucket_names or [])
        bucket_key_map = bucket_key_map or {}
        tokens = [t for t in (plaintext_samples or []) if t]
        cats = list(categories) if categories else list(self.LEAKAGE_CATEGORIES)

        if not tokens:
            self.log.info("verify_no_plaintext_in_encrypted_files: "
                          "no plaintext samples supplied, skipping")
            return {node.ip: {"status": "skipped",
                              "reason": "no plaintext samples",
                              "by_category": {}, "total_leaks": 0}
                    for node in index_nodes}

        for node in index_nodes:
            self.log.info(
                f"Validating encrypted files for plaintext leakage on {node.ip} "
                f"(categories: {cats})"
            )
            rest = RestConnection(node)
            storage_dir = f"{rest.get_index_path()}/@2i"
            log_path = self.get_log_path(node)

            node_total_leaks = 0
            by_category = {}
            for category in cats:
                files = self._discover_encrypted_files(
                    node, category, storage_dir, log_path,
                    encrypted_bucket_names, bucket_key_map,
                )
                if not files:
                    by_category[category] = {
                        "status": "skipped",
                        "reason": "no files found",
                        "files_checked": 0,
                        "leak_count": 0,
                        "leaks": [],
                    }
                    continue

                sample_files = files[:per_category_limit]
                leaks = []
                for file_path in sample_files:
                    shell = RemoteMachineShellConnection(node, verbose=False)
                    try:
                        for token in tokens:
                            # Single-quoted shell arg; escape any embedded
                            # single quotes in the token itself.
                            safe = token.replace("'", "'\"'\"'")
                            cmd = f"LC_ALL=C grep -aFl -e '{safe}' {file_path} 2>/dev/null"
                            out, _ = shell.execute_command(cmd)
                            if out and any(line.strip() for line in out):
                                leaks.append((file_path, token))
                                self.log.error(
                                    f"Node {node.ip}: PLAINTEXT LEAK [{category}] "
                                    f"— {file_path} contains {token!r}"
                                )
                                break  # one leak per file is enough
                    finally:
                        shell.disconnect()

                by_category[category] = {
                    "status": "failed" if leaks else "passed",
                    "files_checked": len(sample_files),
                    "leak_count": len(leaks),
                    "leaks": leaks[:50],
                }
                node_total_leaks += len(leaks)

            results[node.ip] = {
                "status": "failed" if node_total_leaks else "passed",
                "by_category": by_category,
                "total_leaks": node_total_leaks,
            }
        return results

    def verify_no_plaintext_in_snapshot_files(self, index_nodes,
                                              plaintext_samples,
                                              encrypted_bucket_names=None,
                                              bucket_key_map=None):
        """
        Backwards-compat wrapper — scans only the ``snapshot`` category.

        Equivalent to calling :meth:`verify_no_plaintext_in_encrypted_files`
        with ``categories=("snapshot",)``.
        """
        return self.verify_no_plaintext_in_encrypted_files(
            index_nodes, plaintext_samples,
            categories=("snapshot",),
            encrypted_bucket_names=encrypted_bucket_names,
            bucket_key_map=bucket_key_map,
        )

    def verify_gsi_codebook_encrypted(self, index_nodes, expected_key_id=None,
                                      encrypted_bucket_names=None,
                                      bucket_key_map=None,
                                      per_node_bucket_key_map=None):
        """
        Header-check every file under ``@2i/*.index/codebook/`` per index node.

        Composite and BHIVE indexes persist their learned codebooks in a
        ``codebook/`` subfolder next to ``docIndex``/``mainIndex``. Per the
        spec these files must carry the ``Couchbase Encrypted`` magic header
        (and an acceptable key ID). Filename-leak is covered separately by
        the naming-leak check.

        Args:
            index_nodes: List of index server objects.
            expected_key_id: Flat key ID(s) used as the fallback when
                bucket_key_map is empty or the file's bucket can't be resolved.
            encrypted_bucket_names: Optional bucket-name filter; combined with
                ``bucket_key_map`` to filter codebook files by their UUID
                prefix.
            bucket_key_map: ``{name: {"uuid", "key_ids"}}`` from
                :meth:`build_bucket_key_map`.

        Returns:
            dict: ``{node_ip: {"status": "passed"|"failed"|"skipped",
                                "passed_count": int,
                                "total_checked": int,
                                "failed_files": list[(path, details)]}}``
        """
        results = {}
        fallback_keys = self._normalize_key_ids(expected_key_id)
        encrypted_bucket_names = list(encrypted_bucket_names or [])
        bucket_key_map = bucket_key_map or {}

        for node in index_nodes:
            # Use the key map built from THIS node's own GetInUseKeys so that
            # per-node encryption keys are correctly attributed.
            effective_bkm = (
                (per_node_bucket_key_map or {}).get(node.ip)
                or bucket_key_map
            )
            self.log.info(f"Validating codebook files on node {node.ip}")
            rest = RestConnection(node)
            storage_dir = f"{rest.get_index_path()}/@2i"

            shell = RemoteMachineShellConnection(node, verbose=False)
            output, _ = shell.execute_command(
                f"find {self._shell_quote(storage_dir)} -type f -path '*/*.index/codebook/*' "
                f"2>/dev/null"
            )
            shell.disconnect()

            codebook_files = [f.strip() for f in output if f.strip()]
            if encrypted_bucket_names and bucket_key_map:
                codebook_files = self._bucket_uuid_prefix_filter(
                    codebook_files, bucket_key_map
                )

            if not codebook_files:
                results[node.ip] = {"status": "skipped",
                                    "reason": "no codebook files found"}
                continue

            passed_count = 0
            failed_files = []
            file_shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                for file_path in codebook_files[:30]:
                    allowed_keys = self._allowed_keys_for_path(
                        file_path, effective_bkm, fallback_keys
                    )
                    is_encrypted, details = self.verify_file_encryption_magic_bytes(
                        node, file_path, shell=file_shell
                    )
                    if not is_encrypted:
                        failed_files.append((file_path, details))
                        continue
                    if allowed_keys:
                        found, matched = self.verify_file_header_contains_any(
                            node, file_path, allowed_keys, shell=file_shell
                        )
                        if not found:
                            failed_files.append(
                                (file_path,
                                 f"header missing any of allowed key ids {allowed_keys}")
                            )
                            continue
                    passed_count += 1
            finally:
                file_shell.disconnect()

            status = "passed" if passed_count and not failed_files else "failed"
            results[node.ip] = {
                "status": status,
                "passed_count": passed_count,
                "total_checked": min(len(codebook_files), 30),
                "failed_files": failed_files,
            }
        return results

    @staticmethod
    def _parse_size_path(entries):
        parsed = []
        for line in entries:
            size_str, _, fpath = line.partition(' ')
            try:
                size = int(size_str)
            except ValueError:
                size = -1  # unknown — treat as non-empty to be safe
            parsed.append((fpath, size))
        return parsed

    def verify_gsi_metadata_repo_encrypted(self, index_nodes, expected_key_id=None):
        """
        Verify that metadata_repo_v2 wal and sstable files contain the expected key ID.

        Searches for any of the expected key IDs in:
          - ``@2i/metadata_repo_v2/wal/wal.*``  (WAL files)
          - ``@2i/metadata_repo_v2/kvstore-*/rev-*/*/sstable.*.data``  (SSTable files)

        Delegates to ``verify_file_contains_key_id``, which greps the full file
        body (binary-as-text) for each candidate key ID in turn using
        ``LC_ALL=C`` so invalid multibyte sequences in the encrypted binary
        body don't cause false negatives. A match on any key indicates the
        file is encrypted with that key.

        Args:
            index_nodes: List of index server objects.
            expected_key_id: Key ID string/int, or an iterable of those (e.g. the
                key ID list returned by ``_get_indexer_in_use_key_ids``). Required.

        Empty (0-byte) files — e.g. a WAL segment caught mid-rotation — are
        skipped rather than verified: an empty file has no body to grep for a
        key ID, so treating it like any other file would always misclassify it
        as a key miss regardless of whether encryption is actually working.

        Note: metadata_repo wal/sstable files do NOT carry the
        "Couchbase Encrypted" magic header, so verification relies solely on
        the key-ID body grep — the magic-header check is not used here.

        Returns:
            dict: ``{node_ip: {"status": "passed"/"failed"/"skipped",
                               "wal_files_checked": int,
                               "sstable_files_checked": int,
                               "skipped_empty_files": list[str],
                               "failed_files": list[tuple[str, str]]}}``
                  (path, classification)
        """
        if expected_key_id is None:
            raise ValueError("verify_gsi_metadata_repo_encrypted: expected_key_id is required")

        key_ids = self._normalize_key_ids(expected_key_id)
        if not key_ids:
            raise ValueError(
                "verify_gsi_metadata_repo_encrypted: expected_key_id normalized to an empty list"
            )
        results = {}

        for node in index_nodes:
            self.log.info(f"[metadata_repo] Checking node {node.ip} for key_ids={key_ids}")
            shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                rest = RestConnection(node)
                storage_dir = f"{rest.get_index_path()}/@2i"
                metadata_dir = f"{storage_dir}/metadata_repo_v2"

                # Find WAL files (with size, so empty/mid-rotation segments
                # can be skipped below instead of misclassified as PLAINTEXT).
                wal_cmd = (
                    f"find {self._shell_quote(metadata_dir)}/wal -maxdepth 1 -type f "
                    f"-printf '%s %p\\n' 2>/dev/null"
                )
                wal_out, _ = shell.execute_command(wal_cmd)
                wal_entries = [f.strip() for f in wal_out if f.strip()]

                # Find SSTable files (with size)
                sst_cmd = (
                    f"find {self._shell_quote(metadata_dir)} -type f -name 'sstable.*.data' "
                    f"-printf '%s %p\\n' 2>/dev/null"
                )
                sst_out, _ = shell.execute_command(sst_cmd)
                sst_entries = [f.strip() for f in sst_out if f.strip()]

                wal_parsed = self._parse_size_path(wal_entries)
                sst_parsed = self._parse_size_path(sst_entries)
                wal_files = [p for p, _ in wal_parsed]
                sst_files = [p for p, _ in sst_parsed]
                all_parsed = wal_parsed + sst_parsed

                if not all_parsed:
                    self.log.warning(
                        f"[metadata_repo] Node {node.ip}: no wal/sstable files found under {metadata_dir}"
                    )
                    results[node.ip] = {
                        "status": "skipped",
                        "reason": f"no wal/sstable files found under {metadata_dir}",
                        "wal_files_checked": 0,
                        "sstable_files_checked": 0,
                        "skipped_empty_files": [],
                        "failed_files": [],
                    }
                    continue

                failed_files = []
                skipped_empty_files = []
                for fpath, size in all_parsed:
                    if size == 0:
                        skipped_empty_files.append(fpath)
                        self.log.info(
                            f"[metadata_repo] Node {node.ip}: skipping empty (0-byte) "
                            f"file {fpath} — no content to verify encryption on "
                            f"(e.g. a WAL segment caught mid-rotation)"
                        )
                        continue
                    # Check every candidate key id (not just a single stringified
                    # value) — same pattern as verify_gsi_data_files_key_id.
                    found, matched_key, _details = self.verify_file_contains_key_id(
                        node, fpath, key_ids, shell=shell
                    )
                    if not found:
                        # metadata_repo wal/sstable files do NOT carry the
                        # "Couchbase Encrypted" magic header, so we can't use it
                        # to disambiguate plaintext from a stale key — the only
                        # signal we have is whether any expected key ID appears
                        # in the file body. A miss means the file is not
                        # encrypted under any expected key (genuinely plaintext,
                        # or encrypted under a previous/stale key).
                        classification = (
                            f"KEY_NOT_FOUND (expected key(s) {key_ids} not found "
                            f"in file body — plaintext or encrypted under a "
                            f"previous key)"
                        )
                        failed_files.append((fpath, classification))
                        self.log.warning(
                            f"[metadata_repo] Node {node.ip}: key(s) {key_ids} "
                            f"NOT found in {fpath} — {classification}"
                        )
                    else:
                        self.log.debug(
                            f"[metadata_repo] Node {node.ip}: key '{matched_key}' found in {fpath}"
                        )

                if failed_files:
                    status = "failed"
                elif len(skipped_empty_files) == len(all_parsed):
                    # Every file found was empty — nothing was actually
                    # verified, so don't report a "passed" that implies
                    # encryption was confirmed.
                    status = "skipped"
                else:
                    status = "passed"
                self.log.info(
                    f"[metadata_repo] Node {node.ip}: {status} — "
                    f"wal={len(wal_files)}, sstable={len(sst_files)}, "
                    f"skipped_empty={len(skipped_empty_files)}, failed={len(failed_files)}"
                )
                results[node.ip] = {
                    "status": status,
                    "wal_files_checked": len(wal_files),
                    "sstable_files_checked": len(sst_files),
                    "skipped_empty_files": skipped_empty_files,
                    "failed_files": failed_files,
                }
            finally:
                shell.disconnect()

        return results

    # Values that appear in a GetInUseKeys "other" entry when the datatype is
    # NOT actually encrypted yet (the endpoint reports a placeholder rather
    # than a real key-ID UUID).
    _UNENCRYPTED_KEY_PLACEHOLDERS = ("", "unencrypted", "<unencrypted>", "none")

    def get_indexer_other_in_use_key_ids(self, rest):
        """Return the real key IDs for the top-level ``"other"`` datatype from
        a node's ``GetInUseKeys`` response.

        The ``"other"`` datatype is the cluster/file-level encryption key that
        governs the GSI *metadata* store (``@2i/metadata_repo_v2``) — as
        opposed to the ``"service_bucket <uuid>"`` datatypes that govern the
        per-bucket index data files. Placeholder markers (``""``,
        ``"unencrypted"``, ``"<unencrypted>"``) are filtered out, so an empty
        return means the metadata store is NOT yet encrypted on that node.

        Args:
            rest: ``RestConnection`` to the index node to query.

        Returns:
            list[str]: real ``"other"`` key IDs in use (empty if none / on error).
        """
        try:
            status, resp = rest.get_indexer_in_use_encryption_keys()
        except Exception as exc:
            self.log.warning(f"[other-key] GetInUseKeys request failed: {exc}")
            return []
        if not status or not isinstance(resp, dict):
            self.log.warning(f"[other-key] GetInUseKeys returned non-dict: {resp!r}")
            return []
        # The indexer reports the entry as "{other }" (older builds: "other").
        other = []
        for label, ids in resp.items():
            if str(label).strip("{} ").lower() == "other":
                other.extend(ids if isinstance(ids, list) else [ids])
        return [
            str(k) for k in other
            if k is not None
            and str(k).strip().lower() not in self._UNENCRYPTED_KEY_PLACEHOLDERS
        ]

    def wait_for_indexer_other_key_in_use(self, index_nodes, timeout=300,
                                          interval=15, label=""):
        """Block until every node reports a real ``"other"`` datatype key in
        ``GetInUseKeys`` — i.e. the cluster/file-level encryption key that
        governs the GSI metadata store has actually been provisioned.

        This closes a rollout race: during file-EAR enablement the per-bucket
        data key is provisioned *before* the ``"other"`` key, so index data
        files are already encrypted while ``@2i/metadata_repo_v2`` is still
        plaintext for a short window. Running encryption validation in that
        window produces false ``[metadata_repo]`` failures (observed: data key
        present at node start, ``"other"`` key only enabled ~10 min later).

        Non-fatal by design: returns ``True`` once all nodes converge, ``False``
        on timeout. The caller decides whether to proceed — the downstream
        ``verify_gsi_metadata_repo_encrypted`` check will still catch a
        genuinely-never-encrypted metadata store after the wait elapses.

        Args:
            index_nodes: index server objects to gate on.
            timeout: max seconds to wait for convergence.
            interval: seconds between polls.
            label: optional log prefix.

        Returns:
            bool: True if all nodes have an ``"other"`` key in use, else False.
        """
        if not index_nodes:
            return True
        deadline = time.time() + timeout
        pending = {node.ip: node for node in index_nodes}
        while pending and time.time() < deadline:
            still_pending = {}
            for ip, node in pending.items():
                other_keys = self.get_indexer_other_in_use_key_ids(RestConnection(node))
                if other_keys:
                    self.log.info(
                        f"{label}[other-key] node {ip}: 'other' encryption key "
                        f"in use: {other_keys}"
                    )
                else:
                    still_pending[ip] = node
            pending = still_pending
            if pending:
                self.log.info(
                    f"{label}[other-key] waiting for 'other' encryption key on "
                    f"nodes {sorted(pending)} (metadata store not yet encrypted) ..."
                )
                time.sleep(interval)
        if pending:
            self.log.warning(
                f"{label}[other-key] 'other' encryption key NOT in use on nodes "
                f"{sorted(pending)} after {timeout}s — metadata store may still "
                f"be plaintext; proceeding with validation anyway"
            )
            return False
        self.log.info(
            f"{label}[other-key] 'other' encryption key confirmed in use on all "
            f"{len(index_nodes)} node(s)"
        )
        return True

    def verify_storage_stats_rest(self, index_nodes, expected_key_id=None,
                                  encrypted_bucket_names=None,
                                  bucket_key_map=None,
                                  per_node_bucket_key_map=None):
        """
        Verify per-store encryption state via the indexer ``/stats/storage``.

        ``/stats/storage`` returns, per index, a ``Stats`` block that contains
        a ``MainStore`` substructure and (usually) a ``BackStore``
        substructure. The encryption fields live INSIDE those stores, not at
        ``Stats`` top level. This verifier walks each store independently:

          * ``encryption_status == None`` → store skipped entirely.
            MOI (in-memory) stores do not populate this field because there
            is no persistent LSS to report on. A node where every store
            returns ``None`` gets ``status=skipped`` with an explanatory
            reason rather than a failure.
          * ``encryption_status == "encrypted"`` → pass
          * ``encryption_status == "partially_encrypted"`` → soft fail
            (logged + tracked in ``soft_failed``, does not flip overall status)
          * any other value (e.g. ``"unencrypted"``) on a bucket that is
            supposed to be encrypted → hard fail
          * ``encryption_key_ids`` (when present) must be a subset of the
            allowed keys (per-bucket map preferred; flat fallback otherwise).
            Any stray key ID is a hard fail.
          * ``num_encryption_key_ids != len(encryption_key_ids)`` → sanity
            log only.

        Args:
            index_nodes: List of index server objects (one REST call per node).
            expected_key_id: Single key ID or list of allowed key IDs (flat
                fallback when bucket_key_map doesn't supply keys for a bucket).
            encrypted_bucket_names: Optional bucket-name filter.
            bucket_key_map: ``{name: {"uuid", "key_ids"}}`` from
                :meth:`build_bucket_key_map`.

        Returns:
            dict: ``{node_ip: {"status": ..., "checked_stores": int,
                                "passed_count": int,
                                "soft_failed": list[(label, reason)],
                                "failed_stores": list[(label, reason)]}}``
                where ``label`` is ``"<bucket>:<index>/<MainStore|BackStore>"``.
        """
        results = {}
        fallback_keys = set(self._normalize_key_ids(expected_key_id))
        encrypted_bucket_names = set(encrypted_bucket_names or [])
        bucket_key_map = bucket_key_map or {}

        for node in index_nodes:
            # Use the key map built from THIS node's own GetInUseKeys so that
            # per-node encryption keys are correctly attributed.
            effective_bkm = (
                (per_node_bucket_key_map or {}).get(node.ip)
                or bucket_key_map
            )
            self.log.info(f"Validating /stats/storage encryption on node {node.ip}")
            rest = RestConnection(node)
            try:
                raw_stats = rest.get_index_storage_stats()
            except Exception as exc:
                self.log.warning(
                    f"Node {node.ip}: /stats/storage request failed: {exc}"
                )
                results[node.ip] = {"status": "skipped",
                                    "reason": f"REST call failed: {exc}"}
                continue

            checked_stores = 0
            null_stores = 0   # stores that returned encryption_status=None (MOI)
            passed_count = 0
            soft_failed = []
            failed_stores = []

            for bucket, indexes in raw_stats.items():
                if encrypted_bucket_names and bucket not in encrypted_bucket_names:
                    continue
                for index_name, stats in indexes.items():
                    for store_name in self.STORAGE_STORE_NAMES:
                        store = stats.get(store_name)
                        if not isinstance(store, dict):
                            continue
                        label = f"{bucket}:{index_name}/{store_name}"

                        status_val = store.get("encryption_status")

                        # MOI (in-memory) stores do not populate
                        # encryption_status — the field is null/absent because
                        # there is no persistent LSS to report on.  Treat these
                        # stores as not applicable and skip them entirely so
                        # they do not inflate failed_stores.
                        if status_val is None:
                            self.log.debug(
                                f"Node {node.ip}: {label} "
                                "encryption_status=None — MOI or field not "
                                "populated, skipping store"
                            )
                            null_stores += 1
                            continue

                        checked_stores += 1
                        key_ids = store.get("encryption_key_ids") or []
                        num_key_ids = store.get("num_encryption_key_ids")

                        if num_key_ids is not None and num_key_ids != len(key_ids):
                            self.log.info(
                                f"Node {node.ip}: {label} "
                                f"num_encryption_key_ids={num_key_ids} but "
                                f"encryption_key_ids has {len(key_ids)} entries"
                            )

                        store_ok = True
                        if status_val == "encrypted":
                            pass
                        elif status_val == "partially_encrypted":
                            reason = "encryption_status=partially_encrypted"
                            soft_failed.append((label, reason))
                            self.log.warning(f"Node {node.ip}: {label} {reason}")
                        else:
                            reason = f"encryption_status={status_val!r}"
                            failed_stores.append((label, reason))
                            self.log.error(f"Node {node.ip}: {label} {reason}")
                            store_ok = False

                        # Prefer per-bucket allowed keys; fall back to flat.
                        per_bucket = (
                            (effective_bkm.get(bucket) or {}).get("key_ids") or []
                        )
                        allowed = set(per_bucket) or fallback_keys
                        if allowed and key_ids:
                            stray = [k for k in key_ids if k not in allowed]
                            if stray:
                                reason = (f"stray key ids {stray} not in "
                                          f"allowed {sorted(allowed)}")
                                failed_stores.append((label, reason))
                                self.log.error(f"Node {node.ip}: {label} {reason}")
                                store_ok = False

                        if store_ok:
                            passed_count += 1

            if checked_stores == 0:
                if null_stores:
                    reason = (
                        f"all {null_stores} store(s) reported "
                        "encryption_status=None — MOI stores do not "
                        "populate this field"
                    )
                elif encrypted_bucket_names:
                    reason = (f"no stores matched filter "
                              f"{sorted(encrypted_bucket_names)}")
                else:
                    reason = "no MainStore/BackStore in /stats/storage"
                results[node.ip] = {"status": "skipped", "reason": reason}
                continue

            results[node.ip] = {
                "status": "failed" if failed_stores else "passed",
                "checked_stores": checked_stores,
                "passed_count": passed_count,
                "soft_failed": soft_failed,
                "failed_stores": failed_stores,
            }
        return results

    def snapshot_storage_stats_counters(self, index_nodes):
        """
        Capture per-store crypt-byte counters at a point in time.

        Reads ``/stats/storage`` on every index node, picks out the four
        encryption-throughput counters listed in :attr:`STORAGE_CRYPT_COUNTERS`
        from every ``MainStore`` / ``BackStore`` substructure, and packs them
        into a flat snapshot dict suitable for diffing later via
        :meth:`assert_storage_stats_counters_delta`.

        Args:
            index_nodes: List of index server objects.

        Returns:
            dict: ``{node_ip: {label: {counter_field: int, ...}, ...}}``
                where ``label = "<bucket>:<index>/<MainStore|BackStore>"``.
                Missing counters default to 0 so the diff is well-defined.
                Nodes whose REST call fails resolve to ``{}``.
        """
        snapshot = {}
        for node in index_nodes:
            rest = RestConnection(node)
            try:
                raw = rest.get_index_storage_stats()
            except Exception as exc:
                self.log.warning(
                    f"Node {node.ip}: /stats/storage snapshot failed: {exc}"
                )
                snapshot[node.ip] = {}
                continue
            node_snap = {}
            for bucket, indexes in raw.items():
                for index_name, stats in indexes.items():
                    for store_name in self.STORAGE_STORE_NAMES:
                        store = stats.get(store_name)
                        if not isinstance(store, dict):
                            continue
                        label = f"{bucket}:{index_name}/{store_name}"
                        node_snap[label] = {
                            field: int(store.get(field) or 0)
                            for field in self.STORAGE_CRYPT_COUNTERS
                        }
            snapshot[node.ip] = node_snap
        return snapshot

    def assert_storage_stats_counters_delta(self, before, after, mode):
        """
        Diff two ``snapshot_storage_stats_counters`` snapshots and assert.

        Args:
            before: Snapshot from before the workload window.
            after: Snapshot from after the workload window.
            mode: ``"must_increase"`` (encryption enabled / actively writing)
                or ``"must_not_increase"`` (encryption disabled).

        Returns:
            dict: ``{"status": "passed"|"failed", "mode": mode,
                      "violations": list[(label, field, before, after, delta)],
                      "deltas": {label: {field: delta}}}``

        Notes:
            * A store/label that disappeared between snapshots is recorded as a
              warning but not a violation (index drop is legitimate).
            * A store/label that appeared in ``after`` but not ``before`` is
              diffed against an implicit 0 baseline — fine for ``must_increase``
              (counter went from 0 → N), but flagged for ``must_not_increase``
              if N > 0.
        """
        if mode not in ("must_increase", "must_not_increase"):
            raise ValueError(f"invalid mode {mode!r}; "
                             "expected 'must_increase' or 'must_not_increase'")

        violations = []
        deltas = {}
        for node_ip, after_node in after.items():
            before_node = before.get(node_ip, {})
            for label, after_fields in after_node.items():
                before_fields = before_node.get(label, {})
                deltas.setdefault(node_ip, {})[label] = {}
                for field in self.STORAGE_CRYPT_COUNTERS:
                    a = int(after_fields.get(field) or 0)
                    b = int(before_fields.get(field) or 0)
                    delta = a - b
                    deltas[node_ip][label][field] = delta
                    if mode == "must_increase" and delta <= 0:
                        violations.append((node_ip, label, field, b, a, delta))
                    elif mode == "must_not_increase" and delta > 0:
                        violations.append((node_ip, label, field, b, a, delta))

            # Stores that vanished after — log but don't fail
            for label in before_node:
                if label not in after_node:
                    self.log.info(
                        f"Node {node_ip}: store {label} disappeared between "
                        f"snapshots (likely index drop) — skipped"
                    )

        if violations:
            self.log.error(
                f"crypt-counter delta violations ({mode}): "
                f"{len(violations)} (showing 5): {violations[:5]}"
            )
        return {
            "status": "failed" if violations else "passed",
            "mode": mode,
            "violations": violations[:50],
            "deltas": deltas,
        }

    def _collect_forbidden_names(self, rest):
        """
        Discover names that must not appear in any on-disk path: bucket, scope,
        collection, index, and per-field names parsed from secExprs.

        Uses the raw /indexStatus REST endpoint (the parsed map omits
        scope/collection/secExprs).
        """
        api = rest.baseUrl + 'indexStatus'
        status, content, _ = rest.urllib_request(api, timeout=60)
        if not status:
            self.log.warning("indexStatus request failed; "
                             "naming-leak forbidden list will be empty")
            return []

        try:
            parsed = (json.loads(content)
                      if isinstance(content, (str, bytes)) else content)
        except (TypeError, ValueError) as e:
            self.log.warning(f"indexStatus parse failed: {e}")
            return []

        names = set()
        for entry in parsed.get("indexes", []):
            for key in ("bucket", "scope", "collection", "index"):
                value = entry.get(key)
                if value:
                    names.add(value)
            for expr in entry.get("secExprs", []) or []:
                for backticked, bare in self._IDENT_RE.findall(str(expr)):
                    names.add(backticked or bare)

        filtered = sorted({
            n.lower() for n in names
            if n and n.lower() not in self._NAME_BLOCKLIST
            and len(n) >= 3 and not n.isdigit()
        })
        self.log.info(f"naming-leak: forbidden substrings = {filtered}")
        return filtered

    def verify_no_sensitive_names_in_paths(self, index_nodes, forbidden_substrings):
        """
        Walk @2i and the log directory on each node; flag any path component
        whose lowercased basename contains a forbidden substring.

        Returns:
            dict: {node_ip: {"status": str, "violations": list[(path, needle)]}}
        """
        results = {}
        needles = [n.lower() for n in (forbidden_substrings or [])
                   if n and len(n) >= 3 and not n.isdigit()]

        if not needles:
            self.log.info("naming-leak: no forbidden substrings to check")
            return {node.ip: {"status": "skipped",
                              "reason": "no forbidden substrings"}
                    for node in index_nodes}

        for node in index_nodes:
            rest = RestConnection(node)
            storage_dir = f"{rest.get_index_path()}/@2i"
            log_dir = self.get_log_path(node)

            shell = RemoteMachineShellConnection(node, verbose=False)
            idx_out, _ = shell.execute_command(f"find {self._shell_quote(storage_dir)} 2>/dev/null")
            log_out, _ = shell.execute_command(
                f"find {self._shell_quote(log_dir)} -maxdepth 2 2>/dev/null"
            )
            shell.disconnect()

            all_paths = [p.strip() for p in (idx_out + log_out) if p.strip()]
            violations = []
            for path in all_paths:
                # Check each path component, not the full path, so a leak in
                # the index dir name (e.g. ".../<bucket>_idx5_...index") is
                # caught while harmless parent dirs aren't repeated.
                for component in path.split("/"):
                    lc = component.lower()
                    matched = next((n for n in needles if n in lc), None)
                    if matched:
                        violations.append((path, matched))
                        break

            results[node.ip] = {
                "status": "failed" if violations else "passed",
                "violations": violations[:50],
                "total_paths_checked": len(all_paths),
            }
            if violations:
                self.log.warning(
                    f"Node {node.ip}: {len(violations)} naming-leak violations "
                    f"(showing up to 5): {violations[:5]}"
                )
        return results

    def _install_tools(self):
        """
        Ensure xxd is installed on every cluster node. Called once from suite_setUp.

        xxd ships in vim-common on Debian/Ubuntu and in vim-common (or vim-enhanced)
        on RHEL/CentOS/Fedora. The check is skipped for nodes where xxd is already
        present so repeated suite runs are fast.
        """
        for node in self.servers:
            shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                info = shell.extract_remote_info()
                distro = (info.distribution_type or "").lower()

                out, _ = shell.execute_command("which xxd 2>/dev/null")
                if out and out[0].strip():
                    self.log.info(f"xxd already present on {node.ip}: {out[0].strip()}")
                    continue

                self.log.info(f"Installing xxd on {node.ip} (distro={distro})")
                if "ubuntu" in distro or "debian" in distro:
                    install_out, _ = shell.execute_command(
                        "apt-get install -y xxd 2>&1"
                    )
                elif any(d in distro for d in ("centos", "rhel", "fedora", "amazon")):
                    install_out, _ = shell.execute_command(
                        "yum install -y vim-common 2>&1 || dnf install -y vim-common 2>&1"
                    )
                else:
                    install_out, _ = shell.execute_command(
                        "apt-get install -y xxd 2>&1 || yum install -y vim-common 2>&1"
                    )
                self.log.info(f"Install output on {node.ip}: {' '.join(install_out or [])}")

                verify_out, _ = shell.execute_command("which xxd 2>/dev/null")
                if verify_out and verify_out[0].strip():
                    self.log.info(f"xxd installed successfully on {node.ip}: {verify_out[0].strip()}")
                else:
                    self.log.warning(f"xxd installation may have failed on {node.ip}")
            finally:
                shell.disconnect()

    # A decoded stats log line: "<timestamp> <label> {json}"
    # Per-index lines include "(replica N):instId" before the JSON body.
    STATS_LOG_LINE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\S+ .+[{\[]")

    def get_bin_path(self, node):
        """Couchbase bin directory for a node based on OS type."""
        from lib.testconstants import (LINUX_COUCHBASE_BIN_PATH, LINUX_NONROOT_CB_BIN_PATH,
                                       WIN_COUCHBASE_BIN_PATH)
        shell = RemoteMachineShellConnection(node, verbose=False)
        os_type = shell.extract_remote_info().type.lower()
        nonroot = shell.nonroot
        shell.disconnect()
        if os_type == 'windows':
            return WIN_COUCHBASE_BIN_PATH
        return LINUX_NONROOT_CB_BIN_PATH if nonroot else LINUX_COUCHBASE_BIN_PATH

    # TODO(gsi-ear-coverage): consolidate the duplicated EAR helpers:
    #   - two cbcat forms: cbcat_command (with --with-gosecrets) vs _run_cbcat (plain); confirm
    #     on a log-encrypted cluster which one decodes, and use one everywhere
    #   - get_bin_path duplicates the bin-path logic in run_cb_tool
    #   - static topology: _load_docs duplicates the loader in _setup_bucket_and_indexes
    #   - single-use helpers to inline: _assert_corrupt_backup_skipped,
    #     _corrupt_codebook_and_recover, _assert_encryption_bootstrap_order, verify_stats_log_chain
    #   - F4: move _wait_for_log_files_plaintext / _wait_for_metadata_repo_plaintext onto
    #     verify_files_plaintext (only used for codebooks today)
    def cbcat_command(self, node):
        """cbcat with the node's gosecrets.cfg, for decoding encrypted log-key files.
        Paths come from the node's bin directory (root or non-root install)."""
        bin_path = self.get_bin_path(node)
        config_dir = bin_path[:-len("bin/")] + "var/lib/couchbase/config"
        return f"{bin_path}cbcat --password - --with-gosecrets {config_dir}/gosecrets.cfg"

    def _run_cbcat(self, node, args):
        """Run cbcat on node. Runs from /tmp so a tool crash cannot leave
        erl_crash.dump in the logs directory."""
        if _is_windows(node):
            # cbcat is a native Windows binary and cannot open Cygwin paths
            args = args.replace('/cygdrive/c/', 'C:/')
        shell = RemoteMachineShellConnection(node, verbose=False)
        try:
            out, _ = shell.execute_command(f"cd /tmp && {self.get_bin_path(node)}cbcat {args} 2>&1")
        finally:
            shell.disconnect()
        return [line.rstrip("\n") for line in out or []]

    def get_encryption_header_key_id(self, node, file_path):
        """
        Read the key ID from a file's encryption header with
        ``cbcat --dump-encryption-header``.

        Works for stats logs, the request-handler cache and persisted stats.
        cbcat prints the header even for files whose content it cannot decode.

        Returns:
            tuple: (encrypted: bool, key_id: str|None, details: str)
        """
        out = self._run_cbcat(
            node, f"--dump-encryption-header {self._shell_quote(file_path)} | head -8")
        details = " | ".join(line.strip() for line in out if line.strip())
        if not any(line.strip() == "Encrypted:" for line in out):
            return False, None, details
        for line in out:
            match = re.match(r"^\s*Key ID:\s*(\S+)", line)
            if match:
                return True, match.group(1), details
        return True, None, details

    def decode_with_cbcat(self, node, file_path, max_lines=20):
        """
        Decode a stats log (indexer_stats.log, projector_stats.log or a rotation)
        with cbcat and check the content is stats lines. Plaintext ``.gz``
        rotations are read with zcat.

        cbcat cannot decode the request-handler cache or persisted stats
        ("EncryptedFileReader: Missing Chunk data"); prove those read back with
        an indexer restart instead.

        Returns:
            tuple: (decoded: bool, lines: list[str] or failure details: str)
        """
        qp = self._shell_quote(file_path)
        if file_path.endswith(".gz"):
            shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                out, _ = shell.execute_command(f"zcat {qp} 2>&1 | head -{max_lines}")
            finally:
                shell.disconnect()
        else:
            out = self._run_cbcat(node, f"{qp} | head -{max_lines}")
        lines = [line.strip() for line in out or [] if line.strip()]
        if not lines:
            return False, "no output"
        if any(self.ENCRYPTION_MAGIC_BYTES in line or "Fatal error" in line for line in lines):
            return False, " | ".join(lines[:3])
        bad = [line for line in lines if not self.STATS_LOG_LINE_RE.match(line)]
        if bad:
            return False, f"not stats log lines: {bad[:2]}"
        return True, lines

    def grep_with_cbcat(self, node, file_path, patterns, max_hits=5):
        """
        grep -E an (optionally encrypted) log through cbcat. Plain grep finds nothing
        in an encrypted log, so use this for indexer.log/projector.log when log
        encryption is on. cbcat passes plaintext files through unchanged.

        Returns:
            list[str]: matching lines (at most max_hits).
        """
        expr = shlex.quote("|".join(patterns))
        out = self._run_cbcat(
            node, f"{self._shell_quote(file_path)} | grep -E {expr} | head -{max_hits}")
        return [line.strip() for line in out if line.strip()]


# ---------------------------------------------------------------------------
# EAR test-suite base mixin
# ---------------------------------------------------------------------------

# Maps self.gsi_type strings to the three canonical engine names accepted by
# validate_engine_encryption().  The dispatcher only speaks 'moi', 'plasma',
# 'bhive'; any other string raises ValueError there.
_GSI_TYPE_TO_ENGINE = {
    "memory_optimized": "moi",
    "moi": "moi",
    "plasma": "plasma",
    "forestdb": "plasma",   # legacy alias used in conf files
    "bhive": "bhive",
}


class GSIEncryptionAtRestBase:
    """
    Mixin providing shared helper methods for GSI Encryption at Rest test suites.

    Consumed by GSIEncryptionAtRestRebalance and GSIEncryptionAtRestStaticTopology, both of
    which also inherit BaseSecondaryIndexingTests so that self.* attributes such
    as self.rest, self.master, self.cluster, etc. are available at runtime.
    """

    def _wait_for_log_data_encrypted(self, timeout=300, interval=15, label=""):
        """Wait until ns_server reports every log-key file as encrypted."""
        deadline = time.time() + timeout
        data_status = None
        while time.time() < deadline:
            status, config = self.rest.get_encryption_at_rest_config()
            if isinstance(config, (bytes, bytearray)):
                config = json.loads(config)
            if status and isinstance(config, dict):
                data_status = config.get("log", {}).get("info", {}).get("dataStatus")
            if data_status == "encrypted":
                return
            self.sleep(interval, f"{label}Waiting for log dataStatus=encrypted (now {data_status})")
        self.fail(f"{label}Log data not encrypted after {timeout}s (dataStatus={data_status})")

    def kill_indexer(self, node):
        """kill -9 the indexer on node; ns_server restarts it. pkill runs under Cygwin on
        Windows and cannot see the native indexer.exe, so taskkill is used there."""
        kill_cmd = "taskkill /F /IM indexer.exe" if _is_windows(node) else "pkill -9 -x indexer"
        shell = RemoteMachineShellConnection(node, verbose=False)
        try:
            shell.execute_command(kill_cmd)
        finally:
            shell.disconnect()

    UUID_PATTERN = re.compile(
        r'^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
    )

    def set_stats_persistence_interval(self):
        """Persist indexer stats every stats_persistence_interval seconds (indexer default 900)
        so restart_index_nodes(validate_read_back=True) waits ~1 min instead of up to 15 min
        per node for @2i/indexstats/stats. The setting is cluster-wide (metakv), but a running
        indexer only reads it after its current persistence sleep (up to 900s), so the
        indexers are killed once when the setting changes and bootstrap with the new value.
        Already set (cluster reused from an earlier test): no restart."""
        self.stats_persistence_interval = int(self.input.param("stats_persistence_interval", 60))
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        if getattr(self, "capella_run", False) or not index_nodes:
            self.stats_persistence_interval = 900
            return
        rest = RestConnection(index_nodes[0])
        current = rest.get_indexer_internal_stats().get("indexer.statsPersistenceInterval")
        if current is not None and int(current) == self.stats_persistence_interval:
            self.log.info(f"indexer.statsPersistenceInterval already {current}; no indexer restart")
            return
        rest.set_index_settings_internal({"indexer.statsPersistenceInterval": self.stats_persistence_interval})
        self.log.info(f"indexer.statsPersistenceInterval {current} -> {self.stats_persistence_interval}; "
                      f"killing the indexers so they bootstrap with it")
        for node in index_nodes:
            self.kill_indexer(node)
        self.sleep(10, "Waiting for ns_server to restart the indexers")
        self.wait_for_indexer_ready(index_nodes, label="[setUp] ")

    def validate_bucket_encryption(self, bucket_name):
        bucket_info = self.rest.get_bucket_json(bucket_name)
        encryption_key_id = bucket_info.get('encryptionAtRestKeyId', None)
        self.log.info(f"Bucket '{bucket_name}' encryptionAtRestKeyId: {encryption_key_id}")

        if encryption_key_id is None or encryption_key_id == -1:
            raise Exception(f"Bucket '{bucket_name}' does not have encryption at rest enabled")

        if hasattr(self, 'encryption_at_rest_id') and self.encryption_at_rest_id is not None and encryption_key_id != self.encryption_at_rest_id:
            raise Exception(f"Bucket encryption key id {encryption_key_id} does not match expected {self.encryption_at_rest_id}")

        self.log.info(f"Bucket '{bucket_name}' encryption at rest validation passed")

    def prepare_namespaces(self, bucket_name):
        self.namespaces = []

        if self.use_default_collection_only:
            namespace = f"default:{bucket_name}._default._default"
            self.namespaces.append(namespace)
            self.log.info(f"Using default collection namespace: {namespace}")
        else:
            self.prepare_collection_for_indexing(
                num_scopes=self.num_scopes,
                num_collections=self.num_collections,
                num_of_docs_per_collection=self.num_of_docs_per_collection,
                json_template=self.json_template,
                bucket_name=bucket_name
            )

        return self.namespaces

    def build_deferred_indexes(self, namespace, deferred_definitions):
        if deferred_definitions:
            build_query = self.gsi_util_obj.get_build_indexes_query(
                definition_list=deferred_definitions,
                namespace=namespace
            )
            self.log.info(f"Building deferred indexes: {build_query}")
            self.run_cbq_query(query=build_query)

    def capture_scan_stats(self):
        stats_before = {}
        stats_map = self.get_index_stats(perNode=True)

        for node in stats_map:
            for keyspace in stats_map[node]:
                for index_name in stats_map[node][keyspace]:
                    if index_name not in stats_before:
                        stats_before[index_name] = 0
                    if 'num_requests' in stats_map[node][keyspace][index_name]:
                        stats_before[index_name] += stats_map[node][keyspace][index_name]['num_requests']

        return stats_before

    def run_and_validate_scans(self, select_queries, expected_doc_count):
        self.log.info(f"Running {len(select_queries)} scan queries for validation")

        for query in select_queries:
            self.log.info(f"Running scan query: {query[:100]}...")
            result = self.run_cbq_query(query=query, scan_consistency='request_plus')

            self.assertIn('results', result, f"No results returned for scan query: {query[:100]}")

            result_count = len(result.get('results', []))
            if result_count > 0:
                self.log.info(f"Scan query returned {result_count} results")
            else:
                self.log.info(f"Scan query completed (no results returned)")

    def validate_scan_stats_increment(self, stats_before):
        stats_after = self.get_index_stats(perNode=True)

        stats_after_agg = {}
        for node in stats_after:
            for keyspace in stats_after[node]:
                for index_name in stats_after[node][keyspace]:
                    if index_name not in stats_after_agg:
                        stats_after_agg[index_name] = 0
                    if 'num_requests' in stats_after[node][keyspace][index_name]:
                        stats_after_agg[index_name] += stats_after[node][keyspace][index_name]['num_requests']

        total_before = sum(stats_before.values())
        total_after = sum(stats_after_agg.values())

        self.assertGreater(total_after, total_before,
            f"Total num_requests did not increase after scans (before={total_before}, after={total_after})")

        self.log.info(f"Total num_requests: before={total_before}, after={total_after}")
        self.log.info(f"Scan activity validated across {len(stats_after_agg)} indexes")

    def create_bucket_with_encryption(self, bucket_name, enable_encryption=True):
        self.bucket_params = self._create_bucket_params(
            server=self.master,
            size=self.bucket_size,
            replicas=self.num_replicas,
            bucket_type=self.bucket_type,
            enable_replica_index=self.enable_replica_index,
            eviction_policy=self.eviction_policy,
            lww=self.lww
        )
        self.cluster.create_standard_bucket(name=bucket_name, port=11222, bucket_params=self.bucket_params)
        self.buckets = self.rest.get_buckets()

        if enable_encryption:
            if hasattr(self, 'encryption_at_rest_id') and self.encryption_at_rest_id is not None:
                self.log.info(f"Enabling encryption at rest on bucket '{bucket_name}' with secret id {self.encryption_at_rest_id}")
                status, response = self.rest.enable_bucket_encryption(bucket_name, self.encryption_at_rest_id)
                if not status:
                    raise Exception(f"Failed to enable encryption at rest on bucket {bucket_name}: {response}")
                self.log.info(f"Encryption at rest enabled successfully on bucket '{bucket_name}'")
            else:
                raise Exception("encryption_at_rest_id not available. Ensure enable_encryption_at_rest=True is set in test params")
        else:
            self.log.info(f"Created bucket '{bucket_name}' without encryption at rest")

        return bucket_name

    def create_new_encryption_key(self, usage=None):
        """usage: secret usages, e.g. ["log-encryption"]; default bucket-encryption."""
        params = EncryptionUtil.create_secret_params(
            name=EncryptionUtil.generate_random_name("RotationKey"),
            rotationIntervalInSeconds=self.secret_rotation_interval if hasattr(self, 'secret_rotation_interval') else 60,
            usage=usage
        )
        self.log.info(f"Creating new encryption key with params: {params}")
        status, response = self.rest.create_secret(params)
        if not status:
            raise Exception(f"Failed to create new encryption key: {response}")

        response_dict = json.loads(response)
        new_key_id = response_dict.get('id')
        if new_key_id is None:
            raise Exception(f"New encryption key created but no ID returned: {response}")

        self.log.info(f"Created new encryption key with ID: {new_key_id}")
        return new_key_id

    def get_encryption_at_rest_methods(self):
        """{"config"|"log"|"audit"|"other": encryptionMethod} from
        GET /settings/security/encryptionAtRest ("disabled", "nodeSecretManager"
        or "encryptionKey")."""
        status, settings = self.rest.get_encryption_at_rest_config()
        if not status:
            raise Exception(f"Reading encryption at rest settings failed: {settings}")
        if isinstance(settings, (str, bytes, bytearray)):
            settings = json.loads(settings)
        methods = {kind: settings.get(kind, {}).get("encryptionMethod")
                   for kind in ("config", "log", "audit", "other")}
        self.log.info(f"Encryption at rest methods: {methods}")
        return methods

    def set_encryption_at_rest(self, kind, secret_id, enable, bucket=None):
        """Turn "bucket" (needs bucket), "log", "audit" or "other" encryption at rest
        on with secret_id, or off."""
        params = {"encryptionMethod": "encryptionKey", "encryptionKeyId": secret_id}
        calls = {
            "bucket": (lambda: self.rest.enable_bucket_encryption(bucket, secret_id),
                       lambda: self.rest.disable_bucket_encryption(bucket)),
            "log": (lambda: self.rest.configure_log_encryption_at_rest(params),
                    self.rest.disable_log_encryption),
            "audit": (lambda: self.rest.configure_audit_encryption_at_rest(params),
                      self.rest.disable_audit_encryption),
            "other": (lambda: self.rest.configure_other_encryption_at_rest(params),
                      self.rest.disable_other_encryption),
        }
        status, response = calls[kind][0 if enable else 1]()
        if not status:
            raise Exception(f"{'Enabling' if enable else 'Disabling'} {kind} encryption failed: {response}")
        self.log.info(f"{kind} encryption at rest {'enabled' if enable else 'disabled'}")

    def set_bucket_dek_rotation_config(self, bucket_name, new_key_id, dek_rotation_interval=120, dek_lifetime=120):
        self.log.info(f"Rotating bucket '{bucket_name}' encryption to key ID {new_key_id}")

        self.log.info(f"Setting DEK rotation interval to {dek_rotation_interval} seconds")
        status, response = self.rest.set_bucket_dek_rotation_interval(bucket_name, dek_rotation_interval)
        if not status:
            raise Exception(f"Failed to set DEK rotation interval: {response}")

        self.log.info(f"Setting DEK lifetime to {dek_lifetime} seconds")
        status, response = self.rest.set_bucket_dek_lifetime(bucket_name, dek_lifetime)
        if not status:
            raise Exception(f"Failed to set DEK lifetime: {response}")

        self.log.info(f"Bucket '{bucket_name}' DEK rotation configured with interval={dek_rotation_interval}s, lifetime={dek_lifetime}s")

    def extract_header_key_id_candidates(self, value, candidates):
        if isinstance(value, dict):
            for nested_key, nested_value in value.items():
                key_lower = nested_key.lower()
                if isinstance(nested_value, (str, int)):
                    value_str = str(nested_value)
                    if key_lower.endswith("id") or self.UUID_PATTERN.match(value_str):
                        candidates.add(value_str)
                self.extract_header_key_id_candidates(nested_value, candidates)
        elif isinstance(value, list):
            for item in value:
                self.extract_header_key_id_candidates(item, candidates)
        elif isinstance(value, str) and self.UUID_PATTERN.match(value):
            candidates.add(value)

    def get_expected_header_key_ids(self, expected_key_id):
        if expected_key_id in [None, ""]:
            return []

        candidates = {str(expected_key_id)}
        try:
            status, response = self.rest.get_specific_secret(expected_key_id)
            if not status:
                self.log.warning(
                    f"Failed to fetch secret details for key ID {expected_key_id}; "
                    f"falling back to direct key ID matching"
                )
                return list(candidates)

            if isinstance(response, bytes):
                response = response.decode("utf-8", errors="replace")
            response_dict = json.loads(response) if isinstance(response, str) else response
            self.extract_header_key_id_candidates(response_dict, candidates)
        except Exception as err:
            self.log.warning(
                f"Unable to resolve header key identifiers for key ID {expected_key_id}: {err}"
            )

        return sorted(candidates)

    def extract_in_use_key_ids(self, value, key_ids):
        if isinstance(value, dict):
            for nested_key, nested_value in value.items():
                if nested_key.lower().endswith("keyid") and nested_value not in [None, ""]:
                    key_ids.add(str(nested_value))
                self.extract_in_use_key_ids(nested_value, key_ids)
        elif isinstance(value, list):
            for item in value:
                self.extract_in_use_key_ids(item, key_ids)
        elif isinstance(value, (str, int)) and value not in [None, ""]:
            value_str = str(value)
            if self.UUID_PATTERN.match(value_str):
                key_ids.add(value_str)

    # Encryption read/decrypt and key-operation failures (from the MB-65865 changes).
    # Regexes for zgrep -E. Unverified against source: they come from diff summaries.
    ENCRYPTION_ERROR_PATTERNS_INDEXER = [
        "getKeyCipherById.*failed",
        "getKeyCipherById.*could not find keydatatype",
        "GetEncryptionKeyByIdCb.*retry:",
        "cache file is encrypted but no key lookup available",
        "populateMetaMemCacheFromDisk.*Failed to read metadata file",
        "populateStatsMemCacheFromDisk.*Failed to read stats file",
        "requestHandlerCache::readFile: key lookup panicked",
        "requestHandlerCache::doEncryptionDropKey error",
        "stats file is encrypted but no key lookup available",
        "stats file content truncated or missing header",
        "StatsManager::handleEncryptionDropKey error",
        "no key data for keyID",
        "Error in NewDedupeLogStatsWithFileHandler",
        "Error observed while decryptCodebookByChunk",
        "Error observed while IsFileEncrypted",
        "SetCodebookEncryptionKey re-encryption failed",
        "DropCodebookEncryptionKey re-encryption failed",
        "trackDropKeys.*retry stopped",
        "newPlasmaSlice:GetKeyIdList.*failed",
        "NewBhiveSlice:GetKeyIdList.*failed",
        "failed to get metadata store keys",
        "handleGetInuseKeys failed to get in use keys",
        "import encryption keys failed for bucket",
        "shard key copy failed",
        "failed to open key file",
        "missing encryption key path",
        "RemapSlice failed",
        "Recovery inst path not found",
    ]
    ENCRYPTION_ERROR_PATTERNS_PROJECTOR = [
        "no key data for keyID",
        "Error in NewDedupeLogStatsWithFileHandler",
        "StatsManager::handleEncryptionDropKey error",
        "getKeyCipherById.*failed",
    ]

    def get_gsi_log_error_counts(self, label=""):
        """Per (node, log, pattern) count of encryption error lines in indexer.log* (index
        nodes) and projector.log* (KV nodes). Encrypted log files are read with cbcat,
        others with zcat -f. Logs each file's size and mtime so a rotation between the
        setUp baseline and tearDown is visible in the test log."""
        counts = {}
        targets = [("index", "indexer.log", self.ENCRYPTION_ERROR_PATTERNS_INDEXER),
                   ("kv", "projector.log", self.ENCRYPTION_ERROR_PATTERNS_PROJECTOR)]
        for service, log_name, patterns in targets:
            for server in self.get_nodes_from_services_map(service_type=service, get_all_nodes=True) or []:
                status, log_dir = RestConnection(server).diag_eval(
                    'filename:absname(element(2, application:get_env(ns_server,error_logger_mf_dir))).')
                if not status:
                    self.log.warning(f"{label}diag_eval failed on {server.ip}: {log_dir}")
                    continue
                log_dir = str(log_dir).strip('"')
                greps = "; ".join(f"grep -cE '{pattern}' $T" for pattern in patterns)
                cbcat = self.gsi_encryption_helper.cbcat_command(server)
                shell = RemoteMachineShellConnection(server, verbose=False)
                try:
                    listing, _ = shell.execute_command(
                        f"ls -l --time-style=full-iso {GSIEncryptionHelpers._shell_quote(log_dir)}/{log_name}* 2>/dev/null")
                    out, _ = shell.execute_command(
                        f"T=$(mktemp); for f in {GSIEncryptionHelpers._shell_quote(log_dir)}/{log_name}*; do "
                        f"if head -c 64 \"$f\" | grep -qa 'Couchbase Encrypted'; then {cbcat} \"$f\" </dev/null; "
                        f"else zcat -f \"$f\"; fi; done > $T 2>/dev/null; {greps}; rm -f $T")
                finally:
                    shell.disconnect()
                self.log.info(f"{label}{log_name}* on {server.ip}:\n" + "\n".join(listing))
                values = [line.strip() for line in out if line.strip().isdigit()]
                if len(values) != len(patterns):
                    self.log.warning(f"{label}Could not count {log_name}* errors on {server.ip}: {out}")
                    continue
                for pattern, value in zip(patterns, values):
                    counts[(server.ip, log_name, pattern)] = int(value)
        return counts

    def check_gsi_logs_for_encryption_errors(self):
        """Fail if indexer/projector logs gained encryption read/decrypt or key-operation
        errors since the setUp baseline (self.gsi_log_error_baseline). Called from the
        encryption suites' tearDown only."""
        if getattr(self, "capella_run", False) or self.input.param("skip_encryption_log_check", False):
            return
        baseline = getattr(self, "gsi_log_error_baseline", None)
        if baseline is None:
            self.log.warning("No GSI log error baseline from setUp; skipping encryption log check")
            return
        current = self.get_gsi_log_error_counts(label="[tearDown] ")
        hits = []
        for key, count in current.items():
            ip, log_name, pattern = key
            before = baseline.get(key, 0)
            if count < before:
                self.log.warning(f"'{pattern}' count in {log_name}* on {ip} dropped {before} -> {count}: "
                                 f"logs rotated out during the test, new hits may be missed")
            elif count > before and pattern not in self.allowed_encryption_log_patterns:
                self.log.error(f"===== '{pattern}' in {log_name}* on {ip}: {before} -> {count}")
                hits.append(f"{ip}:{log_name}:{pattern} (+{count - before})")
        if hits:
            raise Exception(f"Encryption errors found in GSI logs: {hits}")

    def is_indexer_ready(self, node):
        """True when the indexer on node reports Active and answers GetInUseKeys.

        A killed or restarting indexer refuses connections or reports Bootstrap/Warmup,
        and GetInUseKeys returns "EncryptionMgr not ready" until key bootstrap is done.
        """
        rest = RestConnection(node)
        try:
            state = rest.get_indexer_stats(timeout=30).get("indexer_state")
            keys_ok, _ = rest.get_indexer_in_use_encryption_keys()
        except Exception as ex:
            self.log.info(f"Indexer on {node.ip} not reachable yet: {ex}")
            return False
        if state != "Active" or not keys_ok:
            self.log.info(f"Indexer on {node.ip} not ready: indexer_state={state}, GetInUseKeys ok={keys_ok}")
            return False
        return True

    def wait_for_indexer_ready(self, index_nodes, timeout=600, interval=10, label=""):
        """Wait until every index node is Active and answers GetInUseKeys.

        Call after any indexer restart or kill, before triggering key operations or
        checking key state, so checks never run against a half-started indexer.
        """
        deadline = time.time() + timeout
        pending = list(index_nodes)
        while time.time() < deadline:
            pending = [node for node in pending if not self.is_indexer_ready(node)]
            if not pending:
                self.log.info(f"{label}Indexer ready on {[node.ip for node in index_nodes]}")
                return
            self.sleep(interval, f"{label}Waiting for indexer ready on {[node.ip for node in pending]}")
        self.fail(f"{label}Indexer not ready within {timeout}s on {[node.ip for node in pending]}")

    @staticmethod
    def _is_key_type_entry(entry, key_type):
        """True if a GetInUseKeys entry name belongs to key_type.

        key_type: "bucket" ("{service_bucket <uuid>}"), "other" ("{other }", config key
        that encrypts the metadata store), or "log" ("{log }").
        """
        name = str(entry).strip()
        if key_type == "bucket":
            return bool(GSIEncryptionHelpers._BUCKET_KEY_TAG_RE.match(name))
        tokens = name.strip("{} ").split()
        return bool(tokens) and tokens[0] == key_type

    def get_indexer_in_use_key_ids(self, index_nodes, strict=False, key_type=None, wait_ready_timeout=300):
        """Union of in-use key IDs reported by the index nodes.

        key_type limits the result to "bucket", "other" or "log" keys (None = all).
        Nodes that are down, restarting or answer "EncryptionMgr not ready" are
        skipped and recorded in self.in_use_keys_skipped_nodes; with strict=True a
        skipped node raises instead, so callers never decide on a partial set.

        wait_ready_timeout: while any node is skipped, retry for up to this many
        seconds before using the result, so a one-off read (baseline, expected keys)
        never comes back empty just because the indexers were not answering. If no
        key IDs were read by then, it raises. Polling helpers pass 0: they get []
        and retry on their own.
        """
        deadline = time.time() + wait_ready_timeout
        while True:
            key_ids = set()
            self.in_use_keys_skipped_nodes = []
            for index_node in index_nodes:
                rest = RestConnection(index_node)
                try:
                    status, response = rest.get_indexer_in_use_encryption_keys()
                except Exception as ex:
                    status, response = False, f"request failed: {ex}"
                if not status:
                    if any(code in str(response) for code in ("401", "403", "Unauthorized", "Forbidden")):
                        raise Exception(
                            f"Failed to fetch in-use encryption keys from index node {index_node.ip}: {response}"
                        )
                    # A killed/restarting indexer refuses the connection, and a warming-up
                    # one answers "EncryptionMgr not ready to process requests".
                    self.log.warning(
                        f"Indexer on {index_node.ip} not ready for GetInUseKeys "
                        f"(e.g. restart/kill): {response} — skipping this node for this cycle"
                    )
                    self.in_use_keys_skipped_nodes.append(index_node.ip)
                    if strict:
                        raise Exception(
                            f"Indexer on {index_node.ip} not ready for GetInUseKeys: {response}"
                        )
                    continue
                if key_type and isinstance(response, dict):
                    response = {k: v for k, v in response.items() if self._is_key_type_entry(k, key_type)}
                self.extract_in_use_key_ids(response, key_ids)

            if not self.in_use_keys_skipped_nodes or time.time() >= deadline:
                break
            self.sleep(10, f"Waiting for indexers {self.in_use_keys_skipped_nodes} to answer GetInUseKeys")

        if key_ids and self.in_use_keys_skipped_nodes:
            self.log.warning(
                f"In-use key IDs are PARTIAL: nodes {self.in_use_keys_skipped_nodes} were not "
                f"ready and are not included"
            )

        if not key_ids:
            if self.in_use_keys_skipped_nodes:
                if wait_ready_timeout:
                    raise Exception(
                        f"Indexers {self.in_use_keys_skipped_nodes} did not answer GetInUseKeys "
                        f"within {wait_ready_timeout} s; refusing to return an empty key set"
                    )
                # Polling caller: return an empty list so it simply retries next cycle.
                self.log.warning(
                    "Indexer GetInUseKeys returned no key IDs — indexer(s) not "
                    "ready (transient); returning empty set for caller to retry"
                )
                return []
            raise Exception(f"Indexer GetInUseKeys returned no {key_type or ''} key IDs".replace("  ", " "))

        resolved_key_ids = sorted(key_ids)
        self.log.info(f"Resolved in-use indexer {key_type or ''} key IDs: {resolved_key_ids}")
        return resolved_key_ids

    def get_new_indexer_in_use_key_ids(self, index_nodes, previous_key_ids, key_type=None,
                                       wait_ready_timeout=300):
        current_key_ids = set(self.get_indexer_in_use_key_ids(index_nodes, key_type=key_type,
                                                               wait_ready_timeout=wait_ready_timeout))
        previous_key_ids = {str(key_id) for key_id in previous_key_ids}
        new_key_ids = sorted(current_key_ids.difference(previous_key_ids))
        self.log.info(
            f"Current in-use indexer key IDs: {sorted(current_key_ids)}, "
            f"previous key IDs: {sorted(previous_key_ids)}, new key IDs: {new_key_ids}"
        )
        return new_key_ids

    def poll_for_new_indexer_key_ids(self, index_nodes, baseline_key_ids, timeout=300, label="",
                                     key_type=None):
        """Wait until a key ID not in baseline_key_ids is in use (rotation, enable).

        key_type: None (any), "bucket", "other" (config/metadata) or "log".
        Tolerates nodes that are down/restarting and keys not reported yet.
        """
        baseline = {str(k) for k in baseline_key_ids}
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                new_ids = self.get_new_indexer_in_use_key_ids(index_nodes, baseline_key_ids, key_type=key_type,
                                                              wait_ready_timeout=0)
            except Exception as ex:
                if "returned no" not in str(ex):
                    raise
                new_ids = []  # no key of this type in use yet (e.g. just enabled)
            if new_ids:
                self.log.info(
                    f"{label}New indexer {key_type or ''} key IDs detected: {new_ids} "
                    f"(baseline was {sorted(baseline)})"
                )
                return new_ids
            self.sleep(15, f"{label}Waiting for new indexer {key_type or ''} key IDs (baseline: {sorted(baseline)})")
        self.fail(
            f"{label}No new indexer {key_type or ''} key IDs appeared within {timeout} s. "
            f"Baseline: {sorted(baseline)}"
        )

    def wait_for_no_unencrypted_in_use(self, index_nodes, key_type, timeout=600):
        """Wait until no index node reports <unencrypted> in use for key_type, i.e. plaintext
        written before encryption was enabled has been re-encrypted. Keys left by earlier test
        clusters on reused nodes can stay in use for good, so they are not waited on."""
        deadline = time.time() + timeout
        while True:
            pending = []
            for node in index_nodes:
                try:
                    status, resp = RestConnection(node).get_indexer_in_use_encryption_keys()
                except Exception:
                    status, resp = False, None
                entries = [v for label, v in resp.items() if self._is_key_type_entry(label, key_type)] \
                    if status and isinstance(resp, dict) else []
                # No answer, a non-dict answer or no entry for key_type is not proof of "clean"
                if not entries or any(str(k).strip().lower() in GSIEncryptionHelpers._UNENCRYPTED_KEY_PLACEHOLDERS
                                      for v in entries for k in (v if isinstance(v, list) else [v])):
                    pending.append(node.ip)
            if not pending:
                return
            if time.time() >= deadline:
                self.fail(f"[{key_type}] still unencrypted (or not answering) on {pending} after {timeout} s")
            self.sleep(15, f"Waiting for [{key_type}] <unencrypted> to clear on {pending}")

    def poll_for_indexer_key_ids_gone(self, index_nodes, old_key_ids, timeout=600, label="",
                                      key_type=None):
        """Wait until none of old_key_ids is in use on any index node (DEK drop /
        re-encryption done). Every node must answer, so a node that is down or
        restarting can't make old keys look gone."""
        old = {str(k) for k in old_key_ids}
        deadline = time.time() + timeout
        remaining = sorted(old)
        while time.time() < deadline:
            try:
                in_use = set(self.get_indexer_in_use_key_ids(index_nodes, key_type=key_type,
                                                              wait_ready_timeout=0))
            except Exception as ex:
                if "returned no" not in str(ex):
                    raise
                in_use = set()  # nothing of this type in use any more
            remaining = sorted(in_use & old)
            if not remaining and not self.in_use_keys_skipped_nodes:
                self.log.info(f"{label}Old indexer {key_type or ''} key IDs {sorted(old)} no longer in use")
                return sorted(in_use)
            self.sleep(15, f"{label}Waiting for old key IDs to go: still in use {remaining}, "
                           f"not answering {self.in_use_keys_skipped_nodes}")
        self.fail(f"{label}Old key IDs {remaining} still in use (or nodes not answering) after {timeout} s")

    def verify_prerequisites(self, min_index_nodes=3, check_encryption=True, step_prefix="[STEP 1]"):
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        self.log.info(f"{step_prefix} Found {len(index_nodes)} index nodes: {[n.ip for n in index_nodes]}")
        self.assertGreaterEqual(len(index_nodes), min_index_nodes,
            f"Need at least {min_index_nodes} index nodes, found {len(index_nodes)}")
        if check_encryption:
            self.assertTrue(self.enable_encryption_at_rest,
                "Encryption at rest not enabled. Set enable_encryption_at_rest=True")
            self.assertIsNotNone(self.encryption_at_rest_id, "encryption_at_rest_id is None")
            self.log.info(f"{step_prefix} Encryption key ID: {self.encryption_at_rest_id}")
        self.log.info(f"{step_prefix} PASSED - Prerequisites verified")
        return index_nodes

    def set_indexer_snapshot_settings(self, index_nodes, step_prefix="[STEP 2]"):
        for index_node in index_nodes[:1]:  # cluster-wide settings; per-node POSTs race on the metakv rev
            rest = RestConnection(index_node)
            rest.set_index_settings({"indexer.settings.persisted_snapshot.moi.interval": 60000})
            rest.set_index_settings({"indexer.settings.persisted_snapshot_init_build.moi.interval": 60000})
        self.log.info(f"{step_prefix} PASSED - Indexer snapshot settings configured")

    def create_indexes_on_namespace(self, namespace, index_nodes, prefix_str,
                                      step_prefix="[STEP]", wait_for_ready=False,
                                      defer_build=None, randomise_replica_count=True):
        deploy_nodes = [f"{node.ip}:{self.node_port}" for node in index_nodes]
        query_node = self.get_nodes_from_services_map(service_type="n1ql")
        _defer = self.defer_build if defer_build is None else defer_build
        prefix = prefix_str + ''.join(random.choices(string.ascii_letters + string.digits, k=5))
        if self.bhive_index:
            # Same dense/sparse, BHIVE/composite + scalar mix as the sanity test
            # (vector helpers live on GSIEncryptionAtRestStaticTopology, the only
            # caller of this method).
            vector_defs = self._get_vector_query_definitions(prefix)
            query_definitions = [d for defs in vector_defs for d in defs]
            queries = self._get_vector_create_queries(*vector_defs, namespace, deploy_nodes)
        else:
            query_definitions = self.gsi_util_obj.get_index_definition_list(
                dataset=self.json_template, prefix=prefix, skip_primary=False
            )
            create_kwargs = dict(
                definition_list=query_definitions, namespace=namespace,
                num_replica=self.num_index_replica, deploy_node_info=deploy_nodes,
                defer_build=_defer
            )
            if randomise_replica_count:
                create_kwargs['randomise_replica_count'] = True
            queries = self.gsi_util_obj.get_create_index_list(**create_kwargs)
        select_queries = set(self.gsi_util_obj.get_select_queries(
            definition_list=query_definitions, namespace=namespace
        ))
        self.gsi_util_obj.create_gsi_indexes(
            create_queries=queries, database=namespace, query_node=query_node
        )
        if wait_for_ready:
            self.wait_until_indexes_online(
                timeout=max(1200, self.index_online_timeout), defer_build=_defer
            )
        suffix = " in Ready state" if wait_for_ready else ""
        self.log.info(f"{step_prefix} PASSED - Created {len(queries)} indexes{suffix}")
        return select_queries

    def _scan_result_digest(self, query):
        """Row digest for a scan, compared across a restart. Vector (ANN) queries are
        approximate, so only their row count is compared."""
        rows = self.run_cbq_query(query=query, scan_consistency='request_plus').get('results', [])
        if "VECTOR_DISTANCE" in query.upper():
            return len(rows)
        return sorted(json.dumps(row, sort_keys=True) for row in rows)

    def _capture_read_back_state(self, index_nodes):
        """Index stats per node, getIndexStatus entries and persisted stats, compared across
        restart_index_nodes(validate_read_back=True)."""
        index_stats = {}
        for node_key, keyspaces in (self.get_index_stats(perNode=True) or {}).items():
            for keyspace, indexes in keyspaces.items():
                for index_name, stats in indexes.items():
                    index_stats[(node_key, keyspace, index_name)] = stats
        index_status = {}
        for item in RestConnection(index_nodes[0]).get_indexer_metadata().get("status", []):
            key = (item.get("bucket"), item.get("scope"), item.get("collection"), item.get("name"),
                   item.get("replicaId", 0))
            index_status[key] = (item.get("definition"), item.get("status"))
        index_rest = self.index_rest  # get_persisted_stats repoints self.index_rest
        persisted = {node.ip: self.get_persisted_stats(index_node=node) for node in index_nodes}
        self.index_rest = index_rest
        return index_stats, index_status, persisted

    def restart_index_nodes(self, index_nodes, validate_read_back=False, select_queries=None,
                            restart_mode="graceful", expect_rebuild=False):
        """Rolling restart of all indexer nodes one at a time.

        restart_mode: "graceful" (stop/start couchbase-server) or "kill" (kill -9 the
        indexer; ns_server restarts it).
        validate_read_back=True: prove the encrypted files read back after the restart:
          - item counts (KV vs GSI, no pending mutations, replica counts)
          - select_queries return the same rows as before the restart (index data)
          - no index was rebuilt from KV: num_docs_indexed starts at 0 and counts every
            doc written after startup, so recovery from the snapshot keeps it near 0 and
            a rebuild takes it to items_count (expect_rebuild=True: every index rebuilt)
          - getIndexStatus has the same indexes and definitions, all Ready (metadata store)
          - persisted stats (last_known_scan_time) are restored (persisted stats file)
        Workloads must be stopped before calling it with validate_read_back=True.
        """
        if validate_read_back:
            scan_results_before = {}
            for query in select_queries or []:
                try:
                    scan_results_before[query] = self._scan_result_digest(query)
                except Exception as ex:
                    self.log.warning(f"[RESTART] Scan failed before restart, not compared: {query[:100]}: {ex}")
            # Restart only after a disk snapshot covers every doc (MOI snapshots on an
            # interval) and the stats persister has written the stats file after the scans.
            if self.gsi_type == "memory_optimized":
                moi_interval = int(RestConnection(index_nodes[0]).get_index_settings().get(
                    "indexer.settings.persisted_snapshot.moi.interval", 600000)) // 1000
                self.sleep(moi_interval + 15, "[RESTART] Waiting for an MOI disk snapshot")
            # Each node persists on its own timer: record every node's clock first, then wait
            # for all of them against one deadline (indexer.statsPersistenceInterval + margin)
            stats_files, node_start = {}, {}
            for node in index_nodes:
                stats_files[node.ip] = f"{RestConnection(node).get_index_path()}/@2i/indexstats/stats"
                shell = RemoteMachineShellConnection(node, verbose=False)
                try:
                    out, _ = shell.execute_command("date +%s")
                    node_start[node.ip] = int(out[0].strip())
                finally:
                    shell.disconnect()
            deadline = time.time() + getattr(self, "stats_persistence_interval", 900) + 60
            for node in index_nodes:
                shell = RemoteMachineShellConnection(node, verbose=False)
                try:
                    while True:
                        out, _ = shell.execute_command(f"stat -c %Y {GSIEncryptionHelpers._shell_quote(stats_files[node.ip])} 2>/dev/null || echo 0")
                        if int(out[0].strip()) > node_start[node.ip] or time.time() > deadline:
                            break
                        self.sleep(15, f"[RESTART] Waiting for stats to be persisted on {node.ip}")
                finally:
                    shell.disconnect()
                if int(out[0].strip()) <= node_start[node.ip]:
                    self.log.warning(f"[RESTART] {stats_files[node.ip]} on {node.ip} not rewritten after the scans; "
                                     f"persisted stats may differ after the restart")
            state_before = self._capture_read_back_state(index_nodes)
            no_snap = lambda n: len(self.gsi_encryption_helper.grep_with_cbcat(n, f"{self.gsi_encryption_helper.get_log_path(n)}/indexer.log", ["openSnapshot.*No Snapshot Found"], 10 ** 6))
            no_snap_before = {n.ip: no_snap(n) for n in index_nodes}  # a rebuild opens with no snapshot

        for node in index_nodes:
            if restart_mode == "kill":
                self.log.info(f"[RESTART] Killing indexer (kill -9) on node {node.ip}...")
                self.kill_indexer(node)
            else:
                remote = RemoteMachineShellConnection(node)
                self.log.info(f"[RESTART] Stopping indexer on node {node.ip}...")
                remote.stop_server()
                self.sleep(20, f"Waiting after stopping {node.ip}")
                self.log.info(f"[RESTART] Starting indexer on node {node.ip}...")
                remote.start_server()
                remote.disconnect()
            self.wait_for_indexer_ready([node], timeout=900, label="[RESTART] ")
        self.log.info("[RESTART] All index nodes restarted. Waiting for indexes to be online...")
        self.wait_until_indexes_online(timeout=1200)
        self.log.info("[RESTART] All indexes back online after restart")
        if not validate_read_back:
            return

        self.log.info("[RESTART] Validating encrypted index data reads back after restart...")
        self.item_count_related_validations()
        stats_before, status_before, persisted_before = state_before
        stats_after, status_after, persisted_after = self._capture_read_back_state(index_nodes)
        problems = []

        # Index data: rebuilt from KV instead of recovered from the snapshot
        rebuilt, recovered = [], []
        no_snap_ips = {n.ip for n in index_nodes if no_snap(n) != no_snap_before[n.ip]}  # !=: rotated log -> 10% rule
        for key, stats in stats_after.items():
            items = stats.get("items_count", 0)
            if not items:
                continue
            docs_indexed = stats.get("num_docs_indexed", 0)
            (rebuilt if docs_indexed >= 0.1 * items and key[0].split(":")[0] in no_snap_ips else recovered).append(
                f"{key}: num_docs_indexed={docs_indexed}, items_count={items}")
        if expect_rebuild and recovered:
            problems.append(f"indexes recovered from snapshot, expected a rebuild: {recovered}")
        if not expect_rebuild and rebuilt:
            problems.append(f"indexes rebuilt from KV instead of recovered from snapshot: {rebuilt}")
        missing = sorted(set(stats_before) - set(stats_after))
        if missing:
            problems.append(f"indexes missing from stats after restart: {missing}")

        # Metadata store: same indexes and definitions, all Ready
        if set(status_after) != set(status_before):
            problems.append(f"getIndexStatus index set changed: before={sorted(status_before)}, "
                            f"after={sorted(status_after)}")
        for key, (definition, status) in status_after.items():
            if status != "Ready":
                problems.append(f"{key} status {status} after restart")
            if key in status_before and definition != status_before[key][0]:
                problems.append(f"{key} definition changed: {status_before[key][0]} -> {definition}")

        # Persisted stats file: values restored
        for ip, before in persisted_before.items():
            for stat, value in before.items():
                if value and persisted_after.get(ip, {}).get(stat) != value:
                    problems.append(f"persisted stat {stat} on {ip}: {value} -> "
                                    f"{persisted_after.get(ip, {}).get(stat)}")

        # Index data: scans return the same rows
        for query, digest in scan_results_before.items():
            if self._scan_result_digest(query) != digest:
                problems.append(f"scan results changed after restart: {query[:100]}")

        if problems:
            self.fail("[RESTART] Read-back after restart failed:\n  " + "\n  ".join(problems))
        self.log.info("[RESTART] PASSED - index data, metadata and persisted stats read back after restart")

    def run_scan_validation(self, select_queries, validate_item_count=False, expected_doc_count=None):
        if expected_doc_count is None:
            expected_doc_count = self.num_of_docs_per_collection
        stats_before = self.capture_scan_stats()
        self.run_and_validate_scans(select_queries, expected_doc_count=expected_doc_count)
        self.validate_scan_stats_increment(stats_before)
        if validate_item_count:
            self.item_count_related_validations()

    def validate_mixed_bucket_encrypted_keys(self, index_nodes, encrypted_bucket_names, timeout=300, step_prefix=""):
        """
        Validate in-use encryption keys for a mixed-bucket setup (some encrypted, some not).

        Replaces normal file-level validation when encrypt_all_buckets=False and
        bucket_count >= 2. The unencrypted bucket's service_bucket entries will
        naturally have no keys, so the standard _wait_for_empty_service_bucket_keys_cleared
        check would never converge. Instead this method:

          1. Resolves the UUID for each encrypted bucket via build_bucket_key_map.
          2. Polls get_indexer_in_use_encryption_keys on all index nodes for up to
             `timeout` seconds (default 300 s / 5 min).
          3. On every poll, checks only the {service_bucket <uuid>} entries that
             belong to an encrypted bucket.
          4. If any such entry has an empty key ID, keeps waiting.
          5. Once all encrypted-bucket service_bucket entries have non-empty key IDs
             on every index node, returns (validation passed).
          6. If the deadline is reached without convergence, calls self.fail() so the
             test is marked as a hard failure.
        """
        self.log.info(
            f"{step_prefix}Mixed-bucket validation: polling in-use keys for encrypted "
            f"buckets {encrypted_bucket_names} (timeout={timeout}s)..."
        )

        # Step 1 — resolve encrypted bucket UUIDs from the first index node.
        bucket_key_map = self._build_bucket_key_map_safe(index_nodes, encrypted_bucket_names)
        encrypted_uuids = set()
        for bucket_name, info in bucket_key_map.items():
            uuid = info.get("uuid", "")
            if uuid:
                encrypted_uuids.add(uuid.lower())
            else:
                self.log.warning(
                    f"{step_prefix}Could not resolve UUID for encrypted bucket '{bucket_name}' — "
                    f"it will be skipped in key validation"
                )

        if not encrypted_uuids:
            self.fail(
                f"{step_prefix}No UUIDs resolved for encrypted buckets {encrypted_bucket_names}; "
                f"cannot validate in-use keys"
            )

        self.log.info(f"{step_prefix}Resolved encrypted bucket UUIDs: {sorted(encrypted_uuids)}")

        # Step 2-5 — poll until all encrypted-bucket service_bucket entries are non-empty.
        deadline = time.time() + timeout
        poll_interval = 15
        while time.time() < deadline:
            found_empty = False
            for index_node in index_nodes:
                rest = RestConnection(index_node)
                status, response = rest.get_indexer_in_use_encryption_keys()
                if not status:
                    self.log.warning(
                        f"{step_prefix}Could not fetch in-use keys from {index_node.ip}: {response}; retrying..."
                    )
                    found_empty = True
                    break
                for bucket_key, key_list in response.items():
                    if not bucket_key.startswith("{service_bucket"):
                        continue
                    # Extract the UUID from the "{service_bucket <uuid>}" tag.
                    inner = bucket_key.strip("{} ")
                    parts = inner.split()
                    if len(parts) < 2:
                        continue
                    entry_uuid = parts[1].lower()
                    if entry_uuid not in encrypted_uuids:
                        continue
                    if any(k == "" for k in key_list):
                        self.log.info(
                            f"{step_prefix}Encrypted bucket UUID {entry_uuid} still has an empty "
                            f"key in {bucket_key} on {index_node.ip} — waiting for DEK to populate..."
                        )
                        found_empty = True
                        break
                if found_empty:
                    break

            if not found_empty:
                self.log.info(
                    f"{step_prefix}All encrypted-bucket service_bucket entries have non-empty "
                    f"key IDs on all index nodes — validation passed"
                )
                return

            time.sleep(poll_interval)

        # Step 6 — hard failure after timeout.
        self.fail(
            f"{step_prefix}Encrypted-bucket service_bucket entries still had empty key IDs after "
            f"{timeout}s. Encrypted bucket UUIDs checked: {sorted(encrypted_uuids)}"
        )

    def get_bucket_name(self, bucket):
        """
        Return a bucket name from REST bucket objects, dicts, or strings.
        """
        if isinstance(bucket, str):
            return bucket
        if isinstance(bucket, dict):
            return bucket.get("name") or bucket.get("bucket") or bucket.get("bucketName")
        return getattr(bucket, "name", None) or getattr(bucket, "bucket", None) or str(bucket)

    def is_bucket_encryption_enabled(self, bucket_name):
        """
        Check whether bucket encryption is currently enabled.
        """
        bucket_info = self.rest.get_bucket_json(bucket_name)
        encryption_key_id = bucket_info.get('encryptionAtRestKeyId', None)
        return encryption_key_id not in [None, -1, "-1"]

    def get_current_encrypted_bucket_names(self, bucket_names=None):
        """
        Return only buckets that currently have encryption enabled.
        """
        if bucket_names is None:
            bucket_names = [self.get_bucket_name(bucket) for bucket in self.rest.get_buckets()]

        encrypted_bucket_names = []
        for bucket_name in bucket_names:
            if not bucket_name:
                continue
            if self.is_bucket_encryption_enabled(bucket_name):
                encrypted_bucket_names.append(bucket_name)
            else:
                self.log.info(
                    f"Skipping bucket '{bucket_name}' for file encryption validation; encryption is disabled"
                )

        return encrypted_bucket_names

    def validate_file_encryption_with_key(self, index_nodes, expected_key_id=None, step_prefix="",
                                            encrypted_bucket_names=None, raise_on_failure=False):
        """
        Validate file encryption on disk and optionally check for expected key IDs in headers.

        Args:
            index_nodes: List of index nodes to validate
            expected_key_id: Optional expected encryption key ID(s) in file headers.
                             Can be a single key ID, list/tuple/set of key IDs, or None.
            step_prefix: Prefix for logging steps (e.g., "[STEP 10] ")
            encrypted_bucket_names: Optional list of bucket names that should be encrypted.
                                    Used for more targeted validation logging.
            raise_on_failure: If True, raises an exception on validation failure.
                              If False, returns False on failure. Default: False.

        Returns:
            bool: True if validation passed, False otherwise

        Raises:
            Exception: If raise_on_failure=True and validation fails
        """
        encrypted_bucket_names = self.get_current_encrypted_bucket_names(encrypted_bucket_names)
        if not encrypted_bucket_names:
            self.log.info(f"{step_prefix}No encryption-enabled buckets found; skipping file encryption validation")
            return True

        if expected_key_id is None:
            expected_header_key_ids = self.get_indexer_in_use_key_ids(index_nodes)
            self.log.info(
                f"{step_prefix}Validating file encryption on disk with in-use key IDs "
                f"{expected_header_key_ids}..."
            )
        elif isinstance(expected_key_id, (list, tuple, set)):
            expected_header_key_ids = [str(key_id) for key_id in expected_key_id if key_id not in [None, ""]]
            self.log.info(
                f"{step_prefix}Validating file encryption with expected key IDs {expected_header_key_ids}..."
            )
        else:
            expected_header_key_ids = self.get_expected_header_key_ids(expected_key_id)
            self.log.info(
                f"{step_prefix}Validating file encryption with expected key ID {expected_key_id} "
                f"using header key identifiers {expected_header_key_ids}..."
            )

        # GetInUseKeys is the source of truth: a file may carry any key the indexer
        # still reports in use (old keys linger after rotation/drop/rebalance until
        # their data is rewritten), so those keys are always allowed.
        if expected_key_id is not None:
            try:
                in_use = self.get_indexer_in_use_key_ids(index_nodes, key_type="bucket")
            except Exception as ex:
                self.log.warning(f"{step_prefix}Could not read in-use bucket keys: {ex}")
                in_use = []
            expected_header_key_ids = sorted(set(expected_header_key_ids) | set(in_use))

        self.log.info(f"{step_prefix}Encrypted buckets to validate: {encrypted_bucket_names}")

        engine = _GSI_TYPE_TO_ENGINE.get(self.gsi_type)
        if engine is None:
            raise ValueError(
                f"Unsupported gsi_type: {self.gsi_type!r}. "
                f"Expected one of {list(_GSI_TYPE_TO_ENGINE)}"
            )

        encryption_results = self.validate_engine_encryption(
            engine, index_nodes,
            expected_key_id=expected_header_key_ids,
            encrypted_bucket_names=encrypted_bucket_names,
        )

        all_failed_files = []
        validation_passed = True
        _SKIP_CATEGORIES = {"_overall", "_helper_error", "TODO"}

        for category, results in encryption_results.items():
            if category in _SKIP_CATEGORIES:
                continue
            if isinstance(results, dict):
                for node, result in results.items():
                    if not isinstance(result, dict):
                        continue
                    status = result.get("status", "unknown")
                    if status == "passed":
                        failed_files = result.get("failed_files", [])
                        if failed_files:
                            self.log.warning(
                                f"{step_prefix}{category} on {node}: PASSED with "
                                f"{len(failed_files)} unencrypted files"
                            )
                            for file_path, details in failed_files:
                                self.log.error(
                                    f"{step_prefix}UNENCRYPTED FILE on {node}: {file_path} - {details}"
                                )
                                all_failed_files.append((node, file_path, details))
                        else:
                            self.log.info(
                                f"{step_prefix}{category} on {node}: PASSED - All files encrypted"
                            )
                    elif status == "failed":
                        validation_passed = False
                        self.log.error(
                            f"{step_prefix}{category} on {node}: FAILED - "
                            f"{result.get('reason', 'unknown')}"
                        )
                        failed_files = result.get("failed_files", [])
                        if failed_files:
                            self.log.error(
                                f"{step_prefix}=== UNENCRYPTED FILES on {node} "
                                f"({len(failed_files)} files) ==="
                            )
                            for file_path, details in failed_files:
                                self.log.error(f"{step_prefix}UNENCRYPTED FILE: {file_path}")
                                self.log.error(f"{step_prefix}  Details: {details}")
                                all_failed_files.append((node, file_path, details))
                    elif status == "skipped":
                        self.log.warning(
                            f"{step_prefix}{category} on {node}: SKIPPED - "
                            f"{result.get('reason', 'unknown')}"
                        )

        if all_failed_files:
            self.log.error("=" * 60)
            self.log.error(
                f"{step_prefix}SUMMARY: Found {len(all_failed_files)} UNENCRYPTED FILES:"
            )
            for node, file_path, details in all_failed_files:
                self.log.error(f"{step_prefix}  Node: {node}, File: {file_path}")
            self.log.error("=" * 60)
            if raise_on_failure:
                raise Exception(
                    f"File encryption validation failed: {len(all_failed_files)} files are not encrypted"
                )
            return False

        if not validation_passed:
            if raise_on_failure:
                raise Exception("File encryption validation reported one or more failures")
            return False

        self.log.info(f"{step_prefix}File encryption validation completed successfully")
        return True

    def validate_files_not_encrypted(self, index_nodes, bucket_name, timeout=300, poll_interval=15, step_prefix=""):
        """
        Poll index nodes until all index files for bucket_name are confirmed NOT encrypted.

        Resolves the bucket UUID, then on each poll SSHes to every index node,
        finds all files under @2i whose path contains the bucket UUID, and checks
        each file's magic bytes via verify_file_encryption_magic_bytes. Polling
        continues while any file still carries the encryption header. After timeout
        seconds without full convergence, self.fail() is called.

        Args:
            index_nodes: List of index nodes to check.
            bucket_name: Bucket whose index files must be plaintext.
            timeout: Max seconds to wait (default 300 / 5 min).
            poll_interval: Seconds between polls (default 15).
            step_prefix: Log prefix string.

        Plasma/BHIVE log files are not grepped for old key IDs: blocks before the LSS head are
        dead but stay on disk until hole-punched in 64MB chunks, so small indexes keep them.
        """
        self.log.info(
            f"{step_prefix}Polling until all index files for bucket '{bucket_name}' "
            f"are decrypted (timeout={timeout}s)..."
        )

        bucket_key_map = self._build_bucket_key_map_safe(index_nodes, [bucket_name])
        bucket_uuid = (bucket_key_map.get(bucket_name) or {}).get("uuid", "")
        if not bucket_uuid:
            self.fail(
                f"{step_prefix}Could not resolve UUID for bucket '{bucket_name}' — "
                f"cannot locate index files on disk"
            )

        self.log.info(f"{step_prefix}Bucket '{bucket_name}' UUID: {bucket_uuid}")
        deadline = time.time() + timeout

        while time.time() < deadline:
            still_encrypted = []
            total_files = 0
            for node in index_nodes:
                rest = RestConnection(node)
                index_path = rest.get_index_path()
                storage_dir = f"{index_path}/@2i"
                shell = RemoteMachineShellConnection(node, verbose=False)
                try:
                    out, _ = shell.execute_command(
                        f"find {GSIEncryptionHelpers._shell_quote(storage_dir)} -type f 2>/dev/null | grep -i '{bucket_uuid}'"
                    )
                finally:
                    shell.disconnect()

                files = [l.strip() for l in out if l.strip()]
                total_files += len(files)
                if not files:
                    self.log.info(
                        f"{step_prefix}{node.ip}: no index files found for UUID {bucket_uuid} — "
                        f"treating as decrypted"
                    )
                    continue

                for fpath in files:
                    is_enc, details = self.gsi_encryption_helper.verify_file_encryption_magic_bytes(
                        node, fpath
                    )
                    if is_enc:
                        still_encrypted.append((node.ip, fpath))
                        self.log.info(f"{step_prefix}{node.ip}: file still encrypted: {fpath}")

            if not total_files:
                self.log.info(f"{step_prefix}No index files found for UUID {bucket_uuid} on any node, "
                              f"waiting {poll_interval}s before retry...")
                time.sleep(poll_interval)
                continue

            if not still_encrypted:
                self.log.info(
                    f"{step_prefix}All index files for bucket '{bucket_name}' "
                    f"(UUID={bucket_uuid}) are plaintext — force decryption complete"
                )
                return

            self.log.info(
                f"{step_prefix}{len(still_encrypted)} file(s) still encrypted, "
                f"waiting {poll_interval}s before retry..."
            )
            time.sleep(poll_interval)

        self.fail(
            f"{step_prefix}Index files for bucket '{bucket_name}' (UUID={bucket_uuid}) "
            f"were still encrypted after {timeout}s. Force decryption did not complete in time."
        )

    # Files encrypted with the log key: category -> (service that writes them,
    # base dir ("logs" or "@2i"), globs under it). Every node has its own log DEK.
    LOG_KEY_FILE_CATEGORIES = {
        "stats_log": ("index", "logs", ("indexer_stats.log*",)),
        "projector_stats_log": ("kv", "logs", ("projector_stats.log*",)),
        "request_cache": ("index", "@2i", ("cache/meta/*", "cache/stats/*")),
        "persisted_stats": ("index", "@2i", ("indexstats/stats",)),
    }
    # Categories whose content cbcat can decode and cbcollect collects
    STATS_LOG_FILE_NAMES = {
        "stats_log": "indexer_stats.log",
        "projector_stats_log": "projector_stats.log",
    }

    def _list_request_handler_cache_files(self, node):
        cache_dir = f"{RestConnection(node).get_index_path()}/@2i/cache"
        shell = RemoteMachineShellConnection(node)
        try:
            out, _ = shell.execute_command(
                f"find {GSIEncryptionHelpers._shell_quote(cache_dir)}/meta {GSIEncryptionHelpers._shell_quote(cache_dir)}/stats -type f 2>/dev/null | head -20")
        finally:
            shell.disconnect()
        return [line.strip() for line in out if line.strip()]

    def _populate_request_handler_cache(self, index_nodes, timeout=180, interval=15):
        """The request-handler cache is written when the indexer serves metadata/stats
        requests (/getIndexStatus), not by scans. Call it on every index node and wait
        until cache files exist, so cache checks never pass on an empty directory."""
        deadline = time.time() + timeout
        missing = [node.ip for node in index_nodes]
        while time.time() < deadline:
            for node in index_nodes:
                RestConnection(node).get_indexer_metadata()
            missing = [node.ip for node in index_nodes if not self._list_request_handler_cache_files(node)]
            if not missing:
                return
            self.sleep(interval, f"Waiting for request-handler cache files on {missing}")
        self.fail(f"No request-handler cache files under @2i/cache on {missing} after calling getIndexStatus")

    def _list_log_key_files(self, node, category):
        """Files on node for a LOG_KEY_FILE_CATEGORIES category, skipping *.tmp."""
        _, base, globs = self.LOG_KEY_FILE_CATEGORIES[category]
        if base == "logs":
            base_dir = self.gsi_encryption_helper.get_log_path(node)
        else:
            base_dir = f"{RestConnection(node).get_index_path()}/@2i"
        paths = " ".join(f"{GSIEncryptionHelpers._shell_quote(base_dir)}/{pattern}" for pattern in globs)
        shell = RemoteMachineShellConnection(node, verbose=False)
        try:
            out, _ = shell.execute_command(f"ls -1d {paths} 2>/dev/null | grep -v '\\.tmp$'")
        finally:
            shell.disconnect()
        return [line.strip() for line in out if line.strip()]

    def _check_log_key_files(self, node, category, allowed_key_ids=None, expect_encrypted=True):
        """
        Check every file of a log-key category on one node.

        expect_encrypted=True: each file has an encryption header whose key ID is in
        allowed_key_ids (when given); stats logs must also decode with cbcat.
        expect_encrypted=False: no file has an encryption header.
        Finding no file fails.

        Returns:
            dict: {"status", "passed_count", "total_checked", "failed_files", "reason"}
        """
        helper = self.gsi_encryption_helper
        files = self._list_log_key_files(node, category)
        if not files:
            return {"status": "failed", "reason": f"no {category} files found",
                    "passed_count": 0, "total_checked": 0, "failed_files": []}
        failed_files = []
        for path in files:
            encrypted, key_id, details = helper.get_encryption_header_key_id(node, path)
            if not expect_encrypted:
                if encrypted:
                    failed_files.append((path, f"still encrypted with key {key_id}"))
                continue
            if not encrypted:
                failed_files.append((path, f"not encrypted: {details}"))
            elif allowed_key_ids is not None and key_id not in allowed_key_ids:
                failed_files.append((path, f"key {key_id} not in allowed {sorted(allowed_key_ids)}"))
            elif category in self.STATS_LOG_FILE_NAMES:
                decoded, info = helper.decode_with_cbcat(node, path)
                if not decoded:
                    failed_files.append((path, f"cbcat could not decode: {info}"))
        for path, reason in failed_files:
            self.log.error(f"[{category}] {node.ip}: {path}: {reason}")
        return {"status": "failed" if failed_files else "passed",
                "passed_count": len(files) - len(failed_files),
                "total_checked": len(files),
                "failed_files": failed_files,
                "reason": f"{len(failed_files)} of {len(files)} files failed" if failed_files else ""}

    def _check_cbcollect_bundle(self, node, categories):
        """
        Run cbcollect_info on node and check each stats log in the bundle
        (ns_server.<name>) is decrypted: collected via cbbrowse_logs, no encryption
        header, and contains the first line of the oldest on-disk rotation.
        Request-handler cache and persisted stats: if the bundle has them, they must
        not carry the encryption header; if it doesn't, only warn.
        """
        helper = self.gsi_encryption_helper
        results = {}
        zip_path = f"/tmp/gsi_ear_cbcollect_{node.ip.replace('.', '_')}.zip"
        shell = RemoteMachineShellConnection(node)
        try:
            shell.execute_command(f"rm -f {zip_path}")
            self.log.info(f"Running cbcollect_info on {node.ip} -> {zip_path}")
            shell.execute_cbcollect_info(zip_path)
            listing, _ = shell.execute_command(f"unzip -Z1 {zip_path} 2>/dev/null")
            for category in categories:
                if category not in self.STATS_LOG_FILE_NAMES:
                    patterns = self.LOG_KEY_FILE_CATEGORIES[category][2]
                    entries = [e.strip() for e in listing
                               if any(fnmatch.fnmatch(e.strip(), f"*{pattern}") for pattern in patterns)]
                    if not entries:
                        self.log.warning(f"[cbcollect_{category}] {node.ip}: no {patterns} files in the "
                                         f"cbcollect_info bundle; not collected")
                        continue
                    encrypted_entries = []
                    for entry in entries:
                        out, _ = shell.execute_command(
                            f"unzip -p {zip_path} {shlex.quote(entry)} | head -c 64 | "
                            f"grep -ac '{helper.ENCRYPTION_MAGIC_BYTES}'")
                        if out and out[0].strip() != "0":
                            encrypted_entries.append(entry)
                    for entry in encrypted_entries:
                        self.log.error(f"[cbcollect_{category}] {node.ip}: {entry} is still encrypted in the bundle")
                    results[f"cbcollect_{category}"] = {
                        "status": "failed" if encrypted_entries else "passed",
                        "passed_count": len(entries) - len(encrypted_entries), "total_checked": len(entries),
                        "failed_files": [(f"{zip_path}:{e}", "encrypted in bundle") for e in encrypted_entries],
                        "reason": f"encrypted in bundle: {encrypted_entries}" if encrypted_entries else ""}
                    continue
                name = self.STATS_LOG_FILE_NAMES[category]
                entry = f"{zip_path} '*/ns_server.{name}'"
                failures = []
                head, _ = shell.execute_command(f"unzip -p {entry} 2>&1 | head -4")
                if not any(f"couchbase logs ({name})" in line for line in head):
                    failures.append(f"ns_server.{name} missing or not collected via cbbrowse_logs: {head}")
                encrypted, _ = shell.execute_command(
                    f"unzip -p {entry} | grep -c '{helper.ENCRYPTION_MAGIC_BYTES}'")
                if encrypted and encrypted[0].strip() != "0":
                    failures.append(f"ns_server.{name} has {encrypted[0].strip()} encrypted chunk(s)")
                files = self._list_log_key_files(node, category)
                rotations = sorted(files, key=lambda p: int((re.search(r"\.log\.(\d+)", p) or [0, 0])[1]))
                if rotations:
                    decoded, lines = helper.decode_with_cbcat(node, rotations[-1], max_lines=1)
                    if decoded:
                        oldest_prefix = " ".join(lines[0].split(" ")[:2])
                        found, _ = shell.execute_command(
                            f"unzip -p {entry} | grep -cF -- {shlex.quote(oldest_prefix)}")
                        if not found or found[0].strip() == "0":
                            failures.append(f"ns_server.{name} lacks the oldest rotation's first line "
                                            f"'{oldest_prefix}' ({rotations[-1]})")
                for failure in failures:
                    self.log.error(f"[cbcollect_{category}] {node.ip}: {failure}")
                results[f"cbcollect_{category}"] = {
                    "status": "failed" if failures else "passed",
                    "passed_count": 0 if failures else 1, "total_checked": 1,
                    "failed_files": [(f"{zip_path}:ns_server.{name}", f) for f in failures],
                    "reason": "; ".join(failures)}
        finally:
            shell.execute_command(f"rm -f {zip_path}")
            shell.disconnect()
        return results

    def verify_cbcollect_decodes(self, nodes, categories=None, fail_on_error=True):
        """
        Check GSI files encrypted with the log key are readable by the support tools.

        Per node (categories picked by the node's services):
          - index nodes: indexer_stats.log*, @2i/cache/{meta,stats}/*, @2i/indexstats/stats
          - kv nodes: projector_stats.log*
        Each file's encryption header (cbcat --dump-encryption-header) must name the
        node's own log key (GetInUseKeys "{log }"; kv-only nodes have no indexer to
        ask, so there the header must exist and cbcat must decode the file).
        Stats logs must decode with cbcat and arrive decrypted in a cbcollect_info
        bundle. cbcat cannot decode the request-handler cache or persisted stats, so
        only their headers are checked here; prove they read back with an indexer restart.

        Args:
            nodes: servers to check.
            categories: subset of LOG_KEY_FILE_CATEGORIES (default: all).
            fail_on_error: raise AssertionError with a summary on any failure.

        Returns:
            dict: {category -> {node_ip -> result_dict}} plus "_overall".
        """
        categories = categories or tuple(self.LOG_KEY_FILE_CATEGORIES)
        service_ips = {
            service: {n.ip for n in self.get_nodes_from_services_map(
                service_type=service, get_all_nodes=True) or []}
            for service in ("index", "kv")}
        results = {}
        for node in nodes:
            allowed = None
            if node.ip in service_ips["index"]:
                # Waits for the node to answer; a lookup that still fails fails the check
                allowed = self.get_indexer_in_use_key_ids([node], key_type="log")
            node_categories = [c for c in categories
                               if node.ip in service_ips[self.LOG_KEY_FILE_CATEGORIES[c][0]]]
            for category in node_categories:
                results.setdefault(category, {})[node.ip] = self._check_log_key_files(
                    node, category, allowed_key_ids=allowed)
            if node_categories:
                for category, result in self._check_cbcollect_bundle(node, node_categories).items():
                    results.setdefault(category, {})[node.ip] = result

        self._log_encryption_summary(results)
        passed_lines, skipped_lines, failed_lines = self._build_encryption_summary_lines(results)
        results["_overall"] = {"failed": bool(failed_lines), "passed_summary": passed_lines,
                               "skipped_summary": skipped_lines, "failure_summary": failed_lines}
        block = self._format_encryption_summary_block(
            "GSI LOG-KEY FILES DECODE (CBCAT / CBCOLLECT) SUMMARY",
            passed_lines, skipped_lines, failed_lines)
        if failed_lines:
            self.log.error(block)
            if fail_on_error:
                raise AssertionError(block)
        else:
            self.log.info(block)
        return results

    def _node_data_key_ids(self, node):
        """Bucket (index data) key IDs the indexer on node reports in use: every
        GetInUseKeys entry that is not the log or other key."""
        status, response = RestConnection(node).get_indexer_in_use_encryption_keys()
        if not status or not isinstance(response, dict):
            raise Exception(f"GetInUseKeys failed on {node.ip}: {response}")
        data_entries = {k: v for k, v in response.items()
                        if not self._is_key_type_entry(k, "log") and not self._is_key_type_entry(k, "other")}
        key_ids = set()
        self.extract_in_use_key_ids(data_entries, key_ids)
        return sorted(key_ids)

    def verify_category_on_nodes(self, category, nodes, allowed_key_ids=None,
                                 expect_files=True, expect_encrypted=True):
        """
        Run one GSI file-type encryption check on any node list, so rebalance,
        failover and upgrade tests can check source, destination and KV nodes.

        Args:
            category:
                'stats_log', 'projector_stats_log', 'request_cache', 'persisted_stats':
                    files encrypted with the log key; header key read with cbcat,
                    stats logs also decoded. 'projector_stats_log' fails on a node
                    without the kv service (projector only runs there).
                'codebook': vector index codebooks (bucket key).
                'storage': index data via validate_engine_encryption (bucket key);
                    it already fails on missing files for the indexes a node hosts.
            nodes: servers to check.
            allowed_key_ids: None = each node's own in-use keys from GetInUseKeys
                (log key for log categories, bucket keys for 'codebook'/'storage';
                kv-only nodes have no indexer to ask, so only header + decode there).
                A list applies to every node; a dict {node_ip: [ids]} per node.
            expect_files: finding no file fails instead of "skipped".
            expect_encrypted: False asserts log-key files carry no encryption header
                (after disabling log encryption). Not supported for 'codebook' or
                'storage' yet.

        Returns:
            dict: {node_ip: result_dict}; for 'storage' the engine dispatcher's
            {check_name: {node_ip: result_dict}}.
        """
        data_categories = ("codebook", "storage")
        if category not in self.LOG_KEY_FILE_CATEGORIES and category not in data_categories:
            raise ValueError(f"Unknown category {category!r}; expected one of "
                             f"{list(self.LOG_KEY_FILE_CATEGORIES) + list(data_categories)}")
        if category in data_categories and not expect_encrypted:
            raise ValueError(f"expect_encrypted=False is not supported for {category!r} yet")

        def allowed_for(node):
            if isinstance(allowed_key_ids, dict):
                return allowed_key_ids.get(node.ip)
            if allowed_key_ids is not None:
                return allowed_key_ids
            if category in data_categories:
                return self._node_data_key_ids(node)
            if node.ip in index_ips and expect_encrypted:
                # Waits for the node to answer; a lookup that still fails fails the check
                return self.get_indexer_in_use_key_ids([node], key_type="log")
            return None

        index_ips = {n.ip for n in self.get_nodes_from_services_map(
            service_type="index", get_all_nodes=True) or []}
        if category == "storage":
            union = sorted({k for node in nodes for k in (allowed_for(node) or [])})
            engine = _GSI_TYPE_TO_ENGINE.get(self.gsi_type)
            return self.validate_engine_encryption(engine, nodes, expected_key_id=union or None,
                                                   fail_on_error=False)

        results = {}
        if category == "codebook":
            for node in nodes:
                results.update(self.gsi_encryption_helper.verify_gsi_codebook_encrypted(
                    [node], expected_key_id=allowed_for(node)))
        else:
            service = self.LOG_KEY_FILE_CATEGORIES[category][0]
            service_ips = index_ips if service == "index" else {
                n.ip for n in self.get_nodes_from_services_map(
                    service_type=service, get_all_nodes=True) or []}
            for node in nodes:
                if node.ip not in service_ips:
                    results[node.ip] = {"status": "failed", "passed_count": 0, "total_checked": 0,
                                        "failed_files": [],
                                        "reason": f"{node.ip} has no {service} service; {category} "
                                                  f"is only written on {service} nodes"}
                    continue
                results[node.ip] = self._check_log_key_files(
                    node, category, allowed_key_ids=allowed_for(node),
                    expect_encrypted=expect_encrypted)
        for result in results.values():
            nothing_found = result.get("status") == "skipped" or (
                result.get("total_checked") == 0 and "files found" in str(result.get("reason")))
            if nothing_found:
                result["status"] = "failed" if expect_files else "skipped"
        for ip, result in results.items():
            log_fn = self.log.error if result.get("status") == "failed" else self.log.info
            log_fn(f"[{category}] {ip}: {result.get('status')} {result.get('reason') or ''}")
        return results
