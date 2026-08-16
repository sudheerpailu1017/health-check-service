#!/usr/bin/env python3
from __future__ import annotations

import http.server
import os
import pathlib
import sys
import urllib.error
import urllib.request
from http import HTTPStatus


class SwaggerProxyHandler(http.server.SimpleHTTPRequestHandler):
    repo_root = pathlib.Path(__file__).resolve().parents[1]
    api_base_url = os.environ["HCS_SWAGGER_API_BASE_URL"]

    def _proxy_api(self) -> bool:
        if self.path == "/api/openapi.yaml":
            spec_path = self.repo_root / "api" / "openapi.yaml"
            data = spec_path.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/yaml; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return True

        if self.path.startswith("/api/") or self.path in {"/healthz", "/readyz", "/metrics"}:
            target = self.api_base_url + self.path
            try:
                body = None
                if self.command in {"POST", "PUT", "PATCH"}:
                    content_length = int(self.headers.get("Content-Length", "0"))
                    body = self.rfile.read(content_length) if content_length > 0 else None
                headers = {
                    key: value
                    for key, value in self.headers.items()
                    if key.lower() not in {"host", "content-length", "accept-encoding", "connection"}
                }
                request = urllib.request.Request(target, data=body, headers=headers, method=self.command)
                with urllib.request.urlopen(request) as resp:
                    body = resp.read()
                    self.send_response(resp.status)
                    for key, value in resp.getheaders():
                        if key.lower() in {"transfer-encoding", "connection", "content-length"}:
                            continue
                        self.send_header(key, value)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
            except urllib.error.HTTPError as exc:
                body = exc.read()
                self.send_response(exc.code)
                for key, value in exc.headers.items():
                    if key.lower() in {"transfer-encoding", "connection", "content-length"}:
                        continue
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            return True

        return False

    def do_GET(self) -> None:  # noqa: N802
        if self._proxy_api():
            return
        return super().do_GET()

    def do_HEAD(self) -> None:  # noqa: N802
        if self._proxy_api():
            return
        return super().do_HEAD()

    def do_POST(self) -> None:  # noqa: N802
        if self._proxy_api():
            return
        self.send_error(HTTPStatus.NOT_FOUND)

    def do_PUT(self) -> None:  # noqa: N802
        if self._proxy_api():
            return
        self.send_error(HTTPStatus.NOT_FOUND)

    def do_PATCH(self) -> None:  # noqa: N802
        if self._proxy_api():
            return
        self.send_error(HTTPStatus.NOT_FOUND)

    def do_DELETE(self) -> None:  # noqa: N802
        if self._proxy_api():
            return
        self.send_error(HTTPStatus.NOT_FOUND)


def main() -> int:
    if len(sys.argv) != 3:
        print("usage: swagger-ui-proxy.py <port> <repo-root>", file=sys.stderr)
        return 2

    port = int(sys.argv[1])
    repo_root = pathlib.Path(sys.argv[2])
    os.chdir(repo_root)
    SwaggerProxyHandler.repo_root = repo_root
    handler = SwaggerProxyHandler
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", port), handler)
    print(f"Swagger UI available at: http://127.0.0.1:{port}/docs/swagger-ui/index.html")
    print(f"Swagger API base: {handler.api_base_url}")
    httpd.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
