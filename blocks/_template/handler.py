from __future__ import annotations

import argparse
from pydantic import BaseModel, Field

from blocks.sdk.base import BaseExtractionBlock, BlockContext, BlockOutput
from blocks.sdk.server import serve_block


class CustomOutputSchema(BaseModel):
    summary: str = Field(description="Risultato estratto dal documento")
    char_count: int = Field(ge=0)


class MyCustomBlock(BaseExtractionBlock[CustomOutputSchema]):
    @property
    def name(self) -> str:
        return "my_custom_block_v1"

    @property
    def description(self) -> str:
        return "Template pronto all'uso per un nuovo blocco di estrazione Doc-Puzzle"

    @property
    def supported_mimes(self) -> list[str]:
        return ["application/pdf", "image/png", "image/jpeg"]

    @property
    def output_model(self) -> type[CustomOutputSchema]:
        return CustomOutputSchema

    def process(self, ctx: BlockContext) -> BlockOutput[CustomOutputSchema]:
        text = ctx.pre_extracted_text or f"File: {ctx.file_path.name}"
        return BlockOutput(
            data=CustomOutputSchema(summary=text[:200], char_count=len(text)),
            confidence=1.0,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=0)
    args = parser.parse_args()
    serve_block(MyCustomBlock(), port=args.port, max_workers=1)
