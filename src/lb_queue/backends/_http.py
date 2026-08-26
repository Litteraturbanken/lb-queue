"""Small injectable HTTP boundary used by the Cloudflare adapter."""

from __future__ import annotations

import socket
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Protocol

MAX_RESPONSE_BYTES = 1_000_000


class HttpTransportError(Exception):
    """Base class for sanitized transport failures."""


class HttpTimeoutError(HttpTransportError):
    """The HTTP operation exceeded its configured timeout."""


class HttpConnectionError(HttpTransportError):
    """The HTTP endpoint could not be reached."""


class HttpResponseTooLargeError(HttpTransportError):
    """The HTTP response exceeded the bounded parser input."""


@dataclass(frozen=True, slots=True)
class HttpResponse:
    status: int
    body: bytes


class HttpTransport(Protocol):
    def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes,
        timeout: float,
    ) -> HttpResponse: ...


def _read_bounded(response) -> bytes:
    body = response.read(MAX_RESPONSE_BYTES + 1)
    if len(body) > MAX_RESPONSE_BYTES:
        raise HttpResponseTooLargeError
    return body


class UrllibTransport:
    def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes,
        timeout: float,
    ) -> HttpResponse:
        request = urllib.request.Request(
            url=url,
            data=body,
            headers=headers,
            method=method,
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return HttpResponse(response.status, _read_bounded(response))
        except urllib.error.HTTPError as error:
            return HttpResponse(error.code, _read_bounded(error))
        except TimeoutError as error:
            raise HttpTimeoutError from error
        except urllib.error.URLError as error:
            if isinstance(error.reason, (TimeoutError, socket.timeout)):
                raise HttpTimeoutError from error
            raise HttpConnectionError from error
        except OSError as error:
            raise HttpConnectionError from error
