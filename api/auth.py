"""
api/auth.py

Supabase sign-in for FastAPI.

Every protected route depends on `get_current_user`, which verifies the
Supabase access token and resolves the signed-in person to their VenaNow
profile id (public.users.id). That id is what every row is stored under; it
is not always the auth id (profiles created before sign-up are linked to the
auth account by email on first sign-in).

Tokens are checked with the project's JWT secret when SUPABASE_JWT_SECRET is
set (HS256, older projects), otherwise against the project's published
signing keys (newer projects use asymmetric keys).
"""

from __future__ import annotations

import os
from functools import lru_cache

import jwt
from fastapi import Depends, HTTPException, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from api import db

bearer = HTTPBearer(auto_error=False)


@lru_cache(maxsize=1)
def _jwks_client():
    url = os.getenv("SUPABASE_URL", "").rstrip("/")
    if not url:
        raise HTTPException(status_code=500, detail="Sign-in is not configured.")
    return jwt.PyJWKClient(f"{url}/auth/v1/.well-known/jwks.json")


def verify_token(token: str) -> dict:
    secret = os.getenv("SUPABASE_JWT_SECRET")
    try:
        if secret:
            return jwt.decode(token, secret, algorithms=["HS256"], audience="authenticated")
        key = _jwks_client().get_signing_key_from_jwt(token).key
        return jwt.decode(token, key, algorithms=["RS256", "ES256"], audience="authenticated")
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Session expired. Please sign in again.")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="Invalid sign-in token.")


def get_current_user(credentials: HTTPAuthorizationCredentials = Security(bearer)) -> dict:
    """Return {"auth_id", "user_id", "email"} for the signed-in person, or 401."""
    if not credentials:
        raise HTTPException(status_code=401, detail="Not signed in.")
    claims = verify_token(credentials.credentials)
    auth_id = claims.get("sub")
    user_id = db.app_user_id(auth_id)
    if not user_id:
        raise HTTPException(status_code=403, detail="No VenaNow profile for this account yet.")
    return {"auth_id": auth_id, "user_id": user_id, "email": claims.get("email")}


CurrentUser = Depends(get_current_user)
