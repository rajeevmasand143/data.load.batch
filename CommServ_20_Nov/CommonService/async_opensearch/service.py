from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncGenerator,Callable
from opensearchpy import AsyncOpenSearch
from async_opensearch.config import OpenSearchSettings
from async_opensearch.client import build_async_client,close_async_client
from fastapi import FastAPI, Request

def lifespan_factory(settings:OpenSearchSettings):
    @asynccontextmanager
    async def lifespan(app:FastAPI)->AsyncGenerator[None,None]:
        app.state.OSCLIENT=build_async_client(settings)
        try:
            yield
        finally:
            await close_async_client(app.state.OSCLIENT)
    return lifespan


def dependency(request_attr:str="OSCLIENT")->callable[[Request],AsyncOpenSearch]:
    def _dep(request:Request)->AsyncOpenSearch:
        state = getattr(request,"state",None)
        if state is not None and hasattr(state,request_attr):
            return getattr(state,request_attr)
        return getattr(request.app.state,request_attr)
    return _dep
