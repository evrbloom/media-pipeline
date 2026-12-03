from dataclasses import dataclass
from typing import Mapping, Protocol


@dataclass(frozen=True)
class PublicationMetadata:
    title: str
    description: str


class MediaPolicy(Protocol):
    """Only content decisions; validation and side-effect controls stay in workers."""

    def translation_messages(self, payload: Mapping[str, str]) -> list[dict[str, str]]: ...

    def publication_metadata(
        self,
        *,
        title_zh: str,
        description_zh: str,
        channel: str,
        original_title: str,
        original_description: str,
        url: str,
    ) -> PublicationMetadata: ...

    def upload_options(self) -> list[str]: ...
