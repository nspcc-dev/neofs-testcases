"""
When doing requests to NeoFS, we get JSON output as an automatically decoded
structure from protobuf. Some fields are decoded with boilerplates and binary
values are Base64-encoded.

This module contains functions which rearrange the structure and reencode binary
data from Base64 to Base58.
"""

import base64
import re

import base58

EC_RULE_IDX_FILTER = "$Object:ecPartInfo.ruleIndex"
EC_PART_IDX_FILTER = "$Object:ecPartInfo.partIndex"
EC_PART_HASHES_ATTR = "__NEOFS__EC_PART_HASHES"
EC_RULE_IDX_ATTR = "__NEOFS__EC_RULE_IDX"
EC_PART_IDX_ATTR = "__NEOFS__EC_PART_IDX"
_SHA256_BYTES_LEN = 32
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")


def decode_simple_header(data: dict) -> dict:
    """
    This function reencodes Simple Object header and its attributes.
    """
    try:
        data = decode_common_fields(data)

        # Normalize object attributes
        data["header"]["attributes"] = {attr["key"]: attr["value"] for attr in (data["header"].get("attributes") or [])}
    except Exception as exc:
        raise ValueError(f"failed to decode JSON output: {exc}") from exc

    return data


def decode_split_header(data: dict) -> dict:
    """
    This function rearranges Complex Object header.
    The header holds SplitID, a random unique
    number, which is common among all splitted objects, and IDs of the Linking
    Object and the last splitted Object.
    """
    try:
        data["splitId"] = json_reencode(data["splitId"])
        data["lastPart"] = json_reencode(data["lastPart"]["value"]) if data["lastPart"] else None
        data["link"] = json_reencode(data["link"]["value"]) if data["link"] else None
        data["firstPart"] = json_reencode(data["firstPart"]["value"]) if data["firstPart"] else None
    except Exception as exc:
        raise ValueError(f"failed to decode JSON output: {exc}") from exc

    return data


def decode_linking_object(data: dict) -> dict:
    """
    This function reencodes Linking Object header.
    It contains IDs of child Objects and Split Chain data.
    """
    try:
        data = decode_simple_header(data)
        split = data["header"]["split"]
        split["children"] = [json_reencode(item["value"]) for item in split["children"]]
        split["splitID"] = json_reencode(split["splitID"])
        split["previous"] = json_reencode(split["previous"]["value"]) if split["previous"] else None
        split["parent"] = json_reencode(split["parent"]["value"]) if split["parent"] else None
        split["first"] = json_reencode(split["first"]["value"]) if split["first"] else None
    except Exception as exc:
        raise ValueError(f"failed to decode JSON output: {exc}") from exc

    return data


def decode_storage_group(data: dict) -> dict:
    """
    This function reencodes Storage Group header.
    """
    try:
        data = decode_common_fields(data)
    except Exception as exc:
        raise ValueError(f"failed to decode JSON output: {exc}") from exc

    return data


def decode_tombstone(data: dict) -> dict:
    """
    This function reencodes Tombstone header.
    """
    try:
        data = decode_simple_header(data)
        if data["header"]["sessionToken"] is not None:
            data["header"]["sessionToken"] = decode_session_token(data["header"]["sessionToken"])
        else:
            data["header"]["sessionToken"] = decode_session_tokenv2(data["header"]["sessionTokenV2"])
    except Exception as exc:
        raise ValueError(f"failed to decode JSON output: {exc}") from exc
    return data


def decode_session_token(data: dict) -> dict:
    """
    This function reencodes a fragment of header which contains
    information about session token.
    """
    target = data["body"]["object"]["target"]
    target["container"] = json_reencode(target["container"]["value"])
    target["objects"] = [json_reencode(obj["value"]) for obj in target["objects"]]
    return data


def decode_session_tokenv2(data: dict) -> dict:
    """
    This function reencodes a fragment of header which contains
    information about session token v2.
    """
    target = data["body"]["contexts"][0]
    target["container"] = json_reencode(target["container"]["value"])
    return data


def json_reencode(data: str) -> str:
    """
    According to JSON protocol, binary data (Object/Container/Storage Group IDs, etc)
    is converted to string via Base58 encoder. But we usually operate with Base64-encoded format.
    This function reencodes given Base58 string into the Base64 one.
    """
    return base58.b58encode(base64.b64decode(data)).decode("utf-8")


def encode_for_json(data: str) -> str:
    """
    This function encodes binary data for sending them as protobuf
    structures.
    """
    return base64.b64encode(base58.b58decode(data)).decode("utf-8")


def decode_common_fields(data: dict) -> dict:
    """
    Despite of type (simple/complex Object, Storage Group, etc) every Object
    header contains several common fields.
    This function rearranges these fields.
    """
    data["objectID"] = json_reencode(data["objectID"]["value"])

    header = data["header"]
    header["containerID"] = json_reencode(header["containerID"]["value"])
    header["ownerID"] = json_reencode(header["ownerID"]["value"])
    header["payloadHash"] = json_reencode(header["payloadHash"]["sum"])
    header["version"] = f"v{header['version']['major']}.{header['version']['minor']}"

    return data


def get_ec_part_info(head_info: dict, *, use_header_fields: bool) -> tuple[int, int] | None:
    """Return ``(rule_idx, part_idx)`` from ``header.ecPartInfo`` or legacy ``__NEOFS__EC_*`` attributes."""
    if not use_header_fields:
        attrs = head_info["header"]["attributes"]
        if EC_RULE_IDX_ATTR not in attrs and EC_PART_IDX_ATTR not in attrs:
            return None
        assert EC_RULE_IDX_ATTR in attrs and EC_PART_IDX_ATTR in attrs, (
            f"EC part must have both {EC_RULE_IDX_ATTR} and {EC_PART_IDX_ATTR}, got: {attrs}"
        )
        return int(attrs[EC_RULE_IDX_ATTR]), int(attrs[EC_PART_IDX_ATTR])

    info = head_info["header"].get("ecPartInfo")
    if info is None:
        return None
    assert isinstance(info, dict) and "ruleIndex" in info and "partIndex" in info, (
        f"invalid ecPartInfo header field: {info!r}"
    )
    return int(info["ruleIndex"]), int(info["partIndex"])


def get_ec_part_hashes(head_info: dict, *, use_header_fields: bool) -> list[str] | None:
    """Return lowercase hex SHA-256 hashes from ``header.ecPartHashes`` or legacy ``__NEOFS__EC_PART_HASHES``."""
    if not use_header_fields:
        attrs = head_info["header"]["attributes"]
        if EC_PART_HASHES_ATTR not in attrs:
            return None
        value = attrs[EC_PART_HASHES_ATTR]
        assert value, f"expected non-empty {EC_PART_HASHES_ATTR} attribute"
        hashes = value.split(",")
        for part_hash in hashes:
            assert _SHA256_HEX_RE.fullmatch(part_hash), (
                f"invalid sha256 hex in {EC_PART_HASHES_ATTR}: {part_hash!r} (full value: {value})"
            )
        return hashes

    raw_hashes = head_info["header"].get("ecPartHashes")
    if not raw_hashes:
        return None
    hashes: list[str] = []
    for raw_hash in raw_hashes:
        digest = base64.b64decode(raw_hash, validate=True)
        assert len(digest) == _SHA256_BYTES_LEN, (
            f"invalid sha256 digest length in ecPartHashes: {len(digest)} (raw: {raw_hash!r})"
        )
        hashes.append(digest.hex())
    return hashes
