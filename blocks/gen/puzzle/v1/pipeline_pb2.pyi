from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Iterable as _Iterable, Mapping as _Mapping, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ErrorKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ERROR_KIND_UNSPECIFIED: _ClassVar[ErrorKind]
    ERROR_KIND_INVALID_FILE: _ClassVar[ErrorKind]
    ERROR_KIND_LIMIT_EXCEEDED: _ClassVar[ErrorKind]
    ERROR_KIND_EXTRACTION_SCHEMA: _ClassVar[ErrorKind]
    ERROR_KIND_TRANSIENT: _ClassVar[ErrorKind]
    ERROR_KIND_INTERNAL: _ClassVar[ErrorKind]
    ERROR_KIND_SECURITY: _ClassVar[ErrorKind]
ERROR_KIND_UNSPECIFIED: ErrorKind
ERROR_KIND_INVALID_FILE: ErrorKind
ERROR_KIND_LIMIT_EXCEEDED: ErrorKind
ERROR_KIND_EXTRACTION_SCHEMA: ErrorKind
ERROR_KIND_TRANSIENT: ErrorKind
ERROR_KIND_INTERNAL: ErrorKind
ERROR_KIND_SECURITY: ErrorKind

class DomainError(_message.Message):
    __slots__ = ("kind", "code", "message")
    KIND_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    kind: ErrorKind
    code: str
    message: str
    def __init__(self, kind: _Optional[_Union[ErrorKind, str]] = ..., code: _Optional[str] = ..., message: _Optional[str] = ...) -> None: ...

class InspectAndPrepareRequest(_message.Message):
    __slots__ = ("job_id", "file_uri", "max_bytes", "max_pages", "max_pixels", "max_text_bytes", "skip_text_extraction")
    JOB_ID_FIELD_NUMBER: _ClassVar[int]
    FILE_URI_FIELD_NUMBER: _ClassVar[int]
    MAX_BYTES_FIELD_NUMBER: _ClassVar[int]
    MAX_PAGES_FIELD_NUMBER: _ClassVar[int]
    MAX_PIXELS_FIELD_NUMBER: _ClassVar[int]
    MAX_TEXT_BYTES_FIELD_NUMBER: _ClassVar[int]
    SKIP_TEXT_EXTRACTION_FIELD_NUMBER: _ClassVar[int]
    job_id: str
    file_uri: str
    max_bytes: int
    max_pages: int
    max_pixels: int
    max_text_bytes: int
    skip_text_extraction: bool
    def __init__(self, job_id: _Optional[str] = ..., file_uri: _Optional[str] = ..., max_bytes: _Optional[int] = ..., max_pages: _Optional[int] = ..., max_pixels: _Optional[int] = ..., max_text_bytes: _Optional[int] = ..., skip_text_extraction: bool = ...) -> None: ...

class InspectAndPrepareResponse(_message.Message):
    __slots__ = ("sha256", "detected_mime", "extracted_text", "text_truncated", "requires_ocr", "page_count", "image_width", "image_height", "error")
    SHA256_FIELD_NUMBER: _ClassVar[int]
    DETECTED_MIME_FIELD_NUMBER: _ClassVar[int]
    EXTRACTED_TEXT_FIELD_NUMBER: _ClassVar[int]
    TEXT_TRUNCATED_FIELD_NUMBER: _ClassVar[int]
    REQUIRES_OCR_FIELD_NUMBER: _ClassVar[int]
    PAGE_COUNT_FIELD_NUMBER: _ClassVar[int]
    IMAGE_WIDTH_FIELD_NUMBER: _ClassVar[int]
    IMAGE_HEIGHT_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    sha256: str
    detected_mime: str
    extracted_text: str
    text_truncated: bool
    requires_ocr: bool
    page_count: int
    image_width: int
    image_height: int
    error: DomainError
    def __init__(self, sha256: _Optional[str] = ..., detected_mime: _Optional[str] = ..., extracted_text: _Optional[str] = ..., text_truncated: bool = ..., requires_ocr: bool = ..., page_count: _Optional[int] = ..., image_width: _Optional[int] = ..., image_height: _Optional[int] = ..., error: _Optional[_Union[DomainError, _Mapping]] = ...) -> None: ...

class DescribeRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class DescribeResponse(_message.Message):
    __slots__ = ("name", "version", "description", "supported_mimes", "output_json_schema", "needs_text")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    SUPPORTED_MIMES_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_JSON_SCHEMA_FIELD_NUMBER: _ClassVar[int]
    NEEDS_TEXT_FIELD_NUMBER: _ClassVar[int]
    name: str
    version: str
    description: str
    supported_mimes: _containers.RepeatedScalarFieldContainer[str]
    output_json_schema: str
    needs_text: bool
    def __init__(self, name: _Optional[str] = ..., version: _Optional[str] = ..., description: _Optional[str] = ..., supported_mimes: _Optional[_Iterable[str]] = ..., output_json_schema: _Optional[str] = ..., needs_text: bool = ...) -> None: ...

class ExtractRequest(_message.Message):
    __slots__ = ("job_id", "file_uri", "detected_mime", "pre_extracted_text", "hints")
    class HintsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    JOB_ID_FIELD_NUMBER: _ClassVar[int]
    FILE_URI_FIELD_NUMBER: _ClassVar[int]
    DETECTED_MIME_FIELD_NUMBER: _ClassVar[int]
    PRE_EXTRACTED_TEXT_FIELD_NUMBER: _ClassVar[int]
    HINTS_FIELD_NUMBER: _ClassVar[int]
    job_id: str
    file_uri: str
    detected_mime: str
    pre_extracted_text: str
    hints: _containers.ScalarMap[str, str]
    def __init__(self, job_id: _Optional[str] = ..., file_uri: _Optional[str] = ..., detected_mime: _Optional[str] = ..., pre_extracted_text: _Optional[str] = ..., hints: _Optional[_Mapping[str, str]] = ...) -> None: ...

class ExtractResponse(_message.Message):
    __slots__ = ("block_name", "payload_json", "confidence", "error")
    BLOCK_NAME_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_JSON_FIELD_NUMBER: _ClassVar[int]
    CONFIDENCE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    block_name: str
    payload_json: str
    confidence: float
    error: DomainError
    def __init__(self, block_name: _Optional[str] = ..., payload_json: _Optional[str] = ..., confidence: _Optional[float] = ..., error: _Optional[_Union[DomainError, _Mapping]] = ...) -> None: ...
