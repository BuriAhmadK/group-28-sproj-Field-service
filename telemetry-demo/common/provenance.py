"""Stable identities for the configuration used to interpret telemetry."""
import hashlib
import json


def processing_configuration(equipment, detection):
    document = {
        'contract_version': 1,
        'equipment': equipment.model_dump(mode='json'),
        'detection': detection.model_dump(mode='json'),
    }
    encoded = json.dumps(document, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(encoded.encode()).hexdigest(), document
