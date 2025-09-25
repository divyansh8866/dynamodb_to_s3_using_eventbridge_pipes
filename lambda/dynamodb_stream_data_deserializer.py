# file: lambda_function.py
import base64
import gzip
import json
import os
import sys
from decimal import Decimal
from typing import Any, Dict, List, Optional
from boto3.dynamodb.types import TypeDeserializer
from datetime import datetime, timezone

# -----------------------------
# Configuration via env vars
# -----------------------------
# Which image to emit for INSERT/MODIFY: NEW | OLD | NEW_AND_OLD
IMAGE_CHOICE = os.getenv("IMAGE_CHOICE", "NEW").upper()
# Include DynamoDB Streams metadata in each record
ADD_METADATA = os.getenv("ADD_METADATA", "true").lower() == "true"
# How to serialize Decimal numbers: "float" (default) | "str" | "int"
NUMBER_MODE = os.getenv("NUMBER_MODE", "float").lower()
# When OldImage is missing on REMOVE, emit a minimal keys-only record instead of dropping
EMIT_KEYS_IF_NO_OLD_ON_REMOVE = os.getenv("EMIT_KEYS_IF_NO_OLD_ON_REMOVE", "true").lower() == "true"
# Name of the field to overwrite on REMOVE with the deletion timestamp
UPDATED_AT_FIELD = os.getenv("UPDATED_AT_FIELD", "updated_at")

deser = TypeDeserializer()


def _is_gzip(b: bytes) -> bool:
    return len(b) >= 2 and b[0] == 0x1F and b[1] == 0x8B


def _deserialize_image(img: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Standard AWS SDK way to turn DynamoDB-typed map into native Python."""
    if not img:
        return {}
    return {k: deser.deserialize(v) for k, v in img.items()}


def _json_default(obj: Any):
    """Make objects JSON-serializable: Decimal and set."""
    if isinstance(obj, set):
        return list(obj)
    if isinstance(obj, Decimal):
        if NUMBER_MODE == "str":
            return format(obj, "f")  # lossless
        if NUMBER_MODE == "int":
            try:
                return int(obj)
            except Exception:
                return float(obj)
        return float(obj)  # default: float
    raise TypeError(f"Object of type {type(obj)} is not JSON serializable")


def _epoch_to_iso8601(epoch: Optional[float]) -> str:
    """Return ISO-8601 UTC string from epoch seconds/millis (auto-detect)."""
    if epoch is None:
        return datetime.now(timezone.utc).isoformat()
    # Heuristic: treat large numbers as ms
    e = float(epoch)
    if e > 10_000_000_000:  # > ~Sat Nov 20 2286 in seconds => likely ms
        e = e / 1000.0
    return datetime.fromtimestamp(e, tz=timezone.utc).isoformat()


def _ok(record_id: str, payloads: List[Dict[str, Any]]) -> Dict[str, Any]:
    # Newline-delimited JSON output (NDJSON)
    out_bytes = "\n".join(
        json.dumps(p, default=_json_default, separators=(",", ":"), ensure_ascii=False)
        for p in payloads
    ).encode("utf-8")
    if not out_bytes.endswith(b"\n"):
        out_bytes += b"\n"
    return {
        "recordId": record_id,
        "result": "Ok",
        "data": base64.b64encode(out_bytes).decode("utf-8"),
    }


def _drop(record_id: str, passthrough_b64: str) -> Dict[str, Any]:
    return {"recordId": record_id, "result": "Dropped", "data": passthrough_b64}


def _fail(record_id: str, passthrough_b64: str, err: Exception) -> Dict[str, Any]:
    sys.stderr.write(f"Transform error for record {record_id}: {err}\n")
    return {"recordId": record_id, "result": "ProcessingFailed", "data": passthrough_b64}


def _attach_meta(doc: Dict[str, Any], *, event_name: str, which_image: Optional[str], ddbe: Dict[str, Any], event: Dict[str, Any]) -> Dict[str, Any]:
    if not ADD_METADATA:
        return doc
    meta = {
        "_eventName": event_name,                # will be 'REMOVE' for deletes
        "_image": which_image,                   # 'OLD' or 'NEW'
        "_keys": _deserialize_image(ddbe.get("Keys")) if ddbe.get("Keys") else None,
        "_approxStreamTs": ddbe.get("ApproximateCreationDateTime"),
        "_eventSourceARN": event.get("eventSourceARN"),
        "_eventID": event.get("eventID"),
    }
    # Merge (doc fields win unless meta explicitly overwrites diagnostic keys)
    return {**doc, **meta}


def _transform_firehose_record(record: Dict[str, Any]) -> Dict[str, Any]:
    rec_id = record["recordId"]
    raw = base64.b64decode(record["data"])

    try:
        if _is_gzip(raw):
            raw = gzip.decompress(raw)

        event = json.loads(raw)
        ddbe = event.get("dynamodb", {}) or {}
        event_name = event.get("eventName", "")
        new_img = ddbe.get("NewImage")
        old_img = ddbe.get("OldImage")

        payloads: List[Dict[str, Any]] = []

        if event_name == "REMOVE":
            # ——— Your requested behavior ———
            # Use the full OLD image so deletes still produce a complete row.
            doc = _deserialize_image(old_img) if old_img else {}
            if not doc and EMIT_KEYS_IF_NO_OLD_ON_REMOVE:
                # Fallback to keys-only record if OldImage isn't present
                doc = _deserialize_image(ddbe.get("Keys")) if ddbe.get("Keys") else {}
            if not doc:
                # Nothing meaningful to emit
                return _drop(rec_id, record["data"])

            # Overwrite/insert updated_at with the stream timestamp (deletion time)
            doc[UPDATED_AT_FIELD] = datetime.fromtimestamp(float(ddbe.get("ApproximateCreationDateTime")), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f UTC")
            # Tag as a delete event in metadata; keep actual business columns untouched
            doc = _attach_meta(doc, event_name="REMOVE", which_image="OLD", ddbe=ddbe, event=event)

            payloads.append(doc)

        else:
            # INSERT / MODIFY behavior unchanged
            if IMAGE_CHOICE == "NEW_AND_OLD":
                if old_img:
                    payloads.append(_attach_meta(_deserialize_image(old_img), event_name=event_name, which_image="OLD", ddbe=ddbe, event=event))
                if new_img:
                    payloads.append(_attach_meta(_deserialize_image(new_img), event_name=event_name, which_image="NEW", ddbe=ddbe, event=event))
            elif IMAGE_CHOICE == "OLD":
                payloads.append(_attach_meta(_deserialize_image(old_img), event_name=event_name, which_image="OLD", ddbe=ddbe, event=event))
            else:  # default NEW
                payloads.append(_attach_meta(_deserialize_image(new_img), event_name=event_name, which_image="NEW", ddbe=ddbe, event=event))

        return _ok(rec_id, payloads)

    except Exception as e:
        return _fail(rec_id, record["data"], e)


def lambda_handler(event, context):
    # Firehose invokes with: {"records": [{recordId, data, ...}, ...]}
    return {"records": [_transform_firehose_record(r) for r in event.get("records", [])]}