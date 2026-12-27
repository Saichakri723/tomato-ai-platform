"""A stand-in LLM provider with fixed timing, for measuring gateway overhead."""

import asyncio
import json

from fastapi import FastAPI
from fastapi.responses import StreamingResponse

app = FastAPI()
FIRST_TOKEN_SECONDS = 0.3
CHUNK_SECONDS = 0.05
CHUNKS = 10


@app.post("/openai/v1/chat/completions")
async def completions():
    async def stream():
        await asyncio.sleep(FIRST_TOKEN_SECONDS)
        for i in range(CHUNKS):
            chunk = {"id": "c", "object": "chat.completion.chunk",
                     "choices": [{"index": 0, "delta": {"content": f"word{i} "}}]}
            yield f"data: {json.dumps(chunk)}\n\n"
            await asyncio.sleep(CHUNK_SECONDS)
        usage = {"prompt_tokens": 12, "completion_tokens": CHUNKS, "total_tokens": 12 + CHUNKS}
        yield f"data: {json.dumps({'id': 'c', 'choices': [], 'usage': usage})}\n\ndata: [DONE]\n\n"

    return StreamingResponse(stream(), media_type="text/event-stream")
