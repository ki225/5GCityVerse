"""Serve the single system state every UI switch reads."""
from starlette.responses import JSONResponse


class SystemStateController:
    def __init__(self, context):
        self.context = context

    async def state(self, request):
        return JSONResponse(await self.context.system_state.read(), headers={'Cache-Control': 'no-store'})
