"""Forward the fixed restricted SSH commands over the broker socket."""
import json
import os
import socket

from kiber_analyst.config_paths import runtime_path

MAX_SEARCH_TOKENS = 32
MAX_ARGUMENT_CHARS = 180
SEARCH_DOCUMENT_FLAGS = {
    '--document-id', '--document-version', '--document-status',
    '--document-extraction-version',
}


def normalize_args(args):
    """Keep a multiword search query in one RPC argument after shell parsing."""
    if (not isinstance(args, (list, tuple)) or not args
            or any(not isinstance(value, str) or len(value) > MAX_ARGUMENT_CHARS for value in args)):
        raise ValueError('INVALID_REQUEST')
    normalized = list(args)
    command = normalized[0]
    if command == 'search' and len(normalized) > 4:
        if len(normalized) > MAX_SEARCH_TOKENS:
            raise ValueError('INVALID_REQUEST')
        normalized = [normalized[0], normalized[1], ' '.join(normalized[2:-1]), normalized[-1]]
    elif command in {'search-source', 'search-project'}:
        if len(normalized) > MAX_SEARCH_TOKENS:
            raise ValueError('INVALID_REQUEST')
        prefix_length = 3 if command == 'search-source' else 2
        prefix = normalized[:prefix_length]
        remainder = normalized[prefix_length:]
        option_index = next(
            (index for index, value in enumerate(remainder) if value.startswith('--')),
            len(remainder),
        )
        positional = remainder[:option_index]
        options = remainder[option_index:]
        has_limit = len(positional) > 1
        query_tokens = positional[:-1] if has_limit else positional
        if not query_tokens:
            raise ValueError('INVALID_REQUEST')
        seen = set()
        for index in range(0, len(options), 2):
            if (index + 1 >= len(options) or options[index] not in SEARCH_DOCUMENT_FLAGS
                    or options[index] in seen or not options[index + 1]
                    or options[index + 1].startswith('--')):
                raise ValueError('INVALID_REQUEST')
            seen.add(options[index])
        normalized = [*prefix, ' '.join(query_tokens)]
        if has_limit:
            normalized.append(positional[-1])
        normalized.extend(options)
    if command == 'search-source':
        max_args = 13
    elif command == 'search-project':
        max_args = 12
    elif command == 'ingest-dry-run':
        max_args = 5
    else:
        max_args = 4
    if len(normalized) > max_args:
        raise ValueError('INVALID_REQUEST')
    return normalized


def handle(args):
    if isinstance(args, (list, tuple)) and args and args[0] == 'document-upload':
        import re
        import sys

        from kiber_analyst.document_control import _load_client_socket
        from kiber_analyst.document_transfer import (
            MAX_DOCUMENT_BYTES,
            DocumentTransferError,
            client_upload,
        )

        if (len(args) != 7 or any(not isinstance(value, str) or len(value) > 180
                                  for value in args)
                or not re.fullmatch(r'[0-9]{1,10}', args[5])
                or int(args[5]) > MAX_DOCUMENT_BYTES
                or not re.fullmatch(r'[0-9a-f]{64}', args[6])):
            print('{"ok":false,"error_code":"INVALID_REQUEST"}')
            raise SystemExit(1)
        try:
            result = client_upload(
                project=args[1], source_id=args[2], title=args[3], extension=args[4],
                size_bytes=int(args[5]), sha256=args[6], stream=sys.stdin.buffer,
                socket_path=_load_client_socket(),
            )
            print(json.dumps({"ok": True, **result}))
            return
        except DocumentTransferError as exc:
            print(json.dumps({"ok": False, "error_code": exc.code}))
            raise SystemExit(1) from None
        except ValueError as exc:
            code = str(exc)
            if not re.fullmatch(r"[A-Z][A-Z0-9_]{1,79}", code):
                code = "DOCUMENT_TRANSFER_CONFIG_INVALID"
            print(json.dumps({"ok": False, "error_code": code}))
            raise SystemExit(1) from None

    try:
        normalized = normalize_args(args)
    except ValueError:
        print('{"ok":false,"error_code":"INVALID_REQUEST"}')
        raise SystemExit(1)
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(1800)
            client.connect(os.environ.get("KIBER_ANALYST_BROKER_SOCKET", str(runtime_path("broker.sock"))))
            client.sendall((json.dumps(normalized) + '\n').encode())
            with client.makefile('rb') as response:
                raw = response.readline(65537)
        if len(raw) > 65536 or not raw.endswith(b'\n'):
            raise ValueError
        result = json.loads(raw)
    except (OSError, ValueError):
        result = {'ok': False, 'error_code': 'BROKER_UNAVAILABLE'}
    print(json.dumps(result))
    if not result.get('ok'):
        raise SystemExit(1)


def main() -> None:
    import sys

    handle(sys.argv[1:])
