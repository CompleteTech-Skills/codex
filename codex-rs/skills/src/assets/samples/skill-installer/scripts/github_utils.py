#!/usr/bin/env python3
"""Shared GitHub helpers for skill install scripts."""

from __future__ import annotations

from http.client import HTTPS_PORT
import os
import urllib.error
import urllib.parse
import urllib.request


def _https_origin(url: str) -> tuple[str, int]:
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname:
        raise ValueError(f"Only https:// URLs are permitted: {url!r}")
    port = parsed.port if parsed.port is not None else HTTPS_PORT
    return parsed.hostname, port


class _HTTPSRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        try:
            target = _https_origin(newurl)
        except ValueError as exc:
            raise urllib.error.HTTPError(
                newurl, code, "Invalid HTTPS redirect", headers, fp
            ) from exc
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        if redirected is not None and target != _https_origin(req.full_url):
            # urllib copies the original request headers across redirects.
            redirected.remove_header("Authorization")
        return redirected


def _https_opener() -> urllib.request.OpenerDirector:
    opener = urllib.request.OpenerDirector()
    opener.add_handler(urllib.request.ProxyHandler())
    opener.add_handler(urllib.request.UnknownHandler())
    opener.add_handler(urllib.request.HTTPSHandler())
    opener.add_handler(urllib.request.HTTPDefaultErrorHandler())
    opener.add_handler(_HTTPSRedirectHandler())
    opener.add_handler(urllib.request.HTTPErrorProcessor())
    return opener


def github_request(url: str, user_agent: str) -> bytes:
    _https_origin(url)
    headers = {"User-Agent": user_agent}
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if token:
        headers["Authorization"] = f"token {token}"
    req = urllib.request.Request(url, headers=headers)
    with _https_opener().open(req) as resp:
        return resp.read()


def github_api_contents_url(repo: str, path: str, ref: str) -> str:
    return f"https://api.github.com/repos/{repo}/contents/{path}?ref={ref}"
