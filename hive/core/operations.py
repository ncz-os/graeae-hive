"""Wire identity for a single effect of a control-plane decision."""

import hashlib
import json


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def operation_key(actor, identity, step):
    return digest(["hive-cp-operation-v1", actor, identity, step])
