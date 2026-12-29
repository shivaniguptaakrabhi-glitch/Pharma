"""Web UI & FastAPI entrypoint for pharma-ai-host-v2-py."""

from __future__ import annotations

import uvicorn

from app.config import load_config
from app.web import create_app

app = create_app()


def main() -> None:
    cfg = load_config()
    uvicorn.run(
        app,
        host=cfg.app_host,
        port=cfg.app_port,
        log_level="info",
    )


if __name__ == "__main__":
    main()
