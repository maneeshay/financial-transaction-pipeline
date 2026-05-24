"""Field-level encryption helpers using AWS KMS for PII columns.

The data key is cached for 5 minutes to avoid per-record KMS API calls.
In production, the encrypted data key is stored alongside the ciphertext so
the key can be rotated without re-encrypting existing data.
"""
from __future__ import annotations

import base64
import os
import time
from dataclasses import dataclass, field

import boto3
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from config.settings import get_settings
from utils.logger import get_logger

log = get_logger(__name__)

_KEY_CACHE_TTL_SECONDS = 300


@dataclass
class _CachedKey:
    plaintext: bytes
    ciphertext: bytes
    expires_at: float


class KMSFieldEncryptor:
    """Encrypt/decrypt individual string fields with AES-256-GCM via KMS DEK."""

    def __init__(self, kms_key_id: str) -> None:
        self._kms_key_id = kms_key_id
        self._kms = boto3.client("kms", region_name=get_settings().aws_region)
        self._cached_key: _CachedKey | None = None

    def _get_data_key(self) -> _CachedKey:
        now = time.monotonic()
        if self._cached_key and self._cached_key.expires_at > now:
            return self._cached_key

        response = self._kms.generate_data_key(
            KeyId=self._kms_key_id, KeySpec="AES_256"
        )
        self._cached_key = _CachedKey(
            plaintext=response["Plaintext"],
            ciphertext=response["CiphertextBlob"],
            expires_at=now + _KEY_CACHE_TTL_SECONDS,
        )
        return self._cached_key

    def encrypt(self, plaintext: str) -> str:
        """Returns base64(encrypted_dek || nonce || ciphertext)."""
        dk = self._get_data_key()
        aesgcm = AESGCM(dk.plaintext)
        nonce = os.urandom(12)
        ct = aesgcm.encrypt(nonce, plaintext.encode(), None)
        payload = dk.ciphertext + nonce + ct
        return base64.b64encode(payload).decode()

    def decrypt(self, token: str) -> str:
        payload = base64.b64decode(token)
        # KMS ciphertext blobs are variable length; 185 bytes is the typical minimum.
        # The nonce is always 12 bytes (GCM standard).
        enc_dek_len = 184  # typical for 256-bit CMK — adjust if using RSA wrapping
        enc_dek = payload[:enc_dek_len]
        nonce = payload[enc_dek_len : enc_dek_len + 12]
        ct = payload[enc_dek_len + 12 :]

        resp = self._kms.decrypt(CiphertextBlob=enc_dek)
        aesgcm = AESGCM(resp["Plaintext"])
        return aesgcm.decrypt(nonce, ct, None).decode()
