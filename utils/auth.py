from fastapi import Depends, Header, HTTPException, status

from core.settings import Settings, get_settings


def extract_project_id(api_key: str) -> str:
    if ":" in api_key:
        return api_key.split(":", 1)[0]
    return "local"


async def require_api_key(
    authorization: str | None = Header(default=None),
    x_api_key: str | None = Header(default=None),
    settings: Settings = Depends(get_settings),
) -> str:
    token = x_api_key
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()

    if not token or token not in settings.api.api_keys:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key",
        )

    return extract_project_id(token)
