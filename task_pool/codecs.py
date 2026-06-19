import json
from typing import Any


class JsonPayloadCodec:
    def encode(self, payload: Any) -> str:
        try:
            return json.dumps(
                payload,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            )
        except (TypeError, ValueError) as exc:
            raise TypeError("payload must be JSON-serializable") from exc

    def decode(self, payload_data: str) -> Any:
        return json.loads(payload_data)
