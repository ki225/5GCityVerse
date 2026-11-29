import asyncio
import inspect


async def invoke(function, *args, **kwargs):
    """Run a synchronous port off-loop and await either kind of async result."""
    if inspect.iscoroutinefunction(function):
        return await function(*args, **kwargs)
    value = await asyncio.to_thread(function, *args, **kwargs)
    return await value if inspect.isawaitable(value) else value
