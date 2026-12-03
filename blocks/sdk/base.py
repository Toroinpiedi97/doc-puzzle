from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Generic, TypeVar
from urllib.parse import unquote, urlparse
from pathlib import Path

from pydantic import BaseModel

TOutput = TypeVar("TOutput", bound=BaseModel)


class BlockError(Exception):
    def __init__(self, code: str, message: str, retryable: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.retryable = retryable


class InvalidInputBlockError(BlockError):
    def __init__(self, message: str, code: str = "BLOCK_INVALID_INPUT") -> None:
        super().__init__(code=code, message=message, retryable=False)


class TransientBlockError(BlockError):
    def __init__(self, message: str, code: str = "BLOCK_TRANSIENT") -> None:
        super().__init__(code=code, message=message, retryable=True)


@dataclass(frozen=True)
class BlockContext:
    job_id: str
    file_uri: str
    file_path: Path
    mime: str
    pre_extracted_text: str
    hints: dict[str, str]
    is_active: Callable[[], bool]
    time_remaining: Callable[[], float] = field(default=lambda: 45.0)
    request_id: str = ""
    traceparent: str = ""


@dataclass(frozen=True)
class BlockOutput(Generic[TOutput]):
    data: TOutput
    confidence: float


def resolve_file_uri(file_uri: str) -> Path:
    trimmed = file_uri.strip()
    if not trimmed:
        raise InvalidInputBlockError("file_uri vuoto", code="BLOCK_INVALID_URI")
    if trimmed.startswith("file://"):
        parsed = urlparse(trimmed)
        raw = unquote(parsed.path)
        # Handle Windows drive URIs like /C:/path
        if len(raw) >= 3 and raw[0] == "/" and raw[2] == ":":
            raw = raw[1:]
        return Path(raw)
    return Path(trimmed)


class BaseExtractionBlock(ABC, Generic[TOutput]):
    @property
    @abstractmethod
    def name(self) -> str:
        """Identificativo univoco del blocco."""

    @property
    def version(self) -> str:
        return "1.0.0"

    @property
    def description(self) -> str:
        return ""

    @property
    def needs_text(self) -> bool:
        """Indica se il blocco richiede testo pre-estratto da rust-ingest."""
        return True

    @property
    @abstractmethod
    def supported_mimes(self) -> list[str]:
        """Tipi MIME supportati dal blocco."""

    @property
    @abstractmethod
    def output_model(self) -> type[TOutput]:
        """Modello Pydantic usato per validazione e Describe() JSON Schema."""

    @abstractmethod
    def process(self, ctx: BlockContext) -> BlockOutput[TOutput]:
        """Logica pura di estrazione."""
