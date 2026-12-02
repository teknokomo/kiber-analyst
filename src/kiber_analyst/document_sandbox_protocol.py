"""Linux socket protocol constants shared by the sandbox client and service."""

from __future__ import annotations

import platform
import sys

IDENTITY_CHALLENGE = b"KIBER-DOCUMENT-SANDBOX/1"

# Linux UAPI values. Python does not expose these options on every supported
# build, so the service verifies the architecture before using the ABI.
SO_PASSCRED = 16
SO_PEERCRED = 17
SO_PEERGROUPS = 59
SO_PASSPIDFD = 76
SO_PEERPIDFD = 77
SCM_CREDENTIALS = 2
SCM_PIDFD = 4

_SUPPORTED_MACHINES = {"x86_64", "amd64", "aarch64", "arm64"}


def pidfd_socket_abi_available() -> bool:
    """Return whether this process has the Linux UAPI used by this protocol."""
    return sys.platform == "linux" and platform.machine().lower() in _SUPPORTED_MACHINES
