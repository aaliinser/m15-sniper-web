"""Public pass-through entry wrapper (authentication disabled)."""
from starlette.responses import JSONResponse


def validate_config(password=None, data_keys=None):
    return True


class OwnerAccess:
    def __init__(self, app, password=None, data_keys=None):
        self.app = app

    async def __call__(self, scope, receive, send):
        kind = scope.get("type")
        if kind == "http" and scope.get("path") == "/api/health" and scope.get("method") == "GET":
            await JSONResponse({"status": "ok"})(scope, receive, send)
            return
        await self.app(scope, receive, send)
