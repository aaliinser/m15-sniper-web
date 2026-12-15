"""Owner authentication at the outer deployment entry point, before any app route."""
import base64
import binascii
import hashlib
import hmac
import re
from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse

USERNAME = b'ali'
SITE_ORIGIN = 'https://m15-sniper-web.onrender.com'
NO_STORE = {'Cache-Control':'private, no-store','Vary':'Authorization',
            'Referrer-Policy':'no-referrer','X-Content-Type-Options':'nosniff',
            'Content-Security-Policy':"frame-ancestors 'none'"}
CHALLENGE = {'WWW-Authenticate':'Basic realm="Sniper owner", charset="UTF-8"'}
PASS_PATTERN = re.compile(r'[!-~]{24,128}\Z')


def validate_config(password, data_keys):
    # Fail before Uvicorn can bind when an incomplete release reaches Render.
    if not PASS_PATTERN.fullmatch(password or ''):
        raise RuntimeError('Sniper owner configuration missing or invalid.')
    if not any(k.strip() for k in (data_keys or '').split(',')):
        raise RuntimeError('Sniper market-data configuration missing.')


class OwnerAccess:
    def __init__(self, app, password, data_keys):
        validate_config(password, data_keys)
        self.app = app
        self._expected = hashlib.sha256(USERNAME+b':'+password.encode('ascii')).digest()

    def _authorized(self, header):
        if not header or len(header)>500:
            return False
        scheme, space, encoded = header.partition(' ')
        if not space or scheme.lower()!='basic' or not encoded:
            return False
        try:
            value = base64.b64decode(encoded, validate=True)
        except (binascii.Error, ValueError):
            return False
        return hmac.compare_digest(hashlib.sha256(value).digest(), self._expected)

    async def __call__(self, scope, receive, send):
        kind=scope['type']
        if kind == 'websocket':
            await send({'type':'websocket.close','code':1008})
            return
        if kind != 'http':
            await self.app(scope, receive, send)
            return
        path, method=scope['path'],scope['method']
        head_public = path=='/api/health' and method=='HEAD'
        if path=='/api/health' and method in ('GET','HEAD'):
            if head_public:
                from starlette.responses import Response
                await Response(status_code=200, headers=NO_STORE)(scope,receive,send)
            else:
                await JSONResponse({'status':'ok'},headers=NO_STORE)(scope,receive,send)
            return
        headers=Headers(scope=scope)
        credentials=headers.getlist('authorization')
        if len(credentials)!=1 or not self._authorized(credentials[0]):
            await JSONResponse({'detail':'Owner sign-in required.'},status_code=401,
                               headers={**NO_STORE,**CHALLENGE})(scope,receive,send)
            return
        # Prevent an unrelated webpage from reading or triggering authenticated APIs.
        # A top-level navigation to the dashboard root remains usable from a message link.
        origin=headers.get('origin')
        fetch_site=headers.get('sec-fetch-site')
        landing=path=='/' and method in ('GET','HEAD') and headers.get('sec-fetch-mode')=='navigate' and headers.get('sec-fetch-dest')=='document'
        if (origin is not None and origin!=SITE_ORIGIN) or (
            not landing and fetch_site not in (None,'none','same-origin')
        ):
            await JSONResponse({'detail':'Cross-origin request denied.'},status_code=403,
                               headers=NO_STORE)(scope,receive,send)
            return
        async def send_private(message):
            if message['type']=='http.response.start':
                h=MutableHeaders(scope=message)
                for k,v in NO_STORE.items():
                    h[k]=v
            await send(message)
        await self.app(scope,receive,send_private)
