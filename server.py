"""Authenticated entry point for the exact existing Render start command."""
import os
from owner_access import OwnerAccess, validate_config

_password=os.environ.get('SNIPER_DASHBOARD_PASSWORD','')
_keys=os.environ.get('TWELVE_DATA_KEYS','')
validate_config(_password,_keys)
from dashboard import app as _dashboard  # noqa: E402
app=OwnerAccess(_dashboard,_password,_keys)
del _password,_keys
__all__=['app']
