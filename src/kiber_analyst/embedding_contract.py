"""Model identity shared by provider, search, and MCP code."""

MODEL = "gemini-embedding-2"
DIMENSIONS = 1536
MODEL_KEY = f"{MODEL}:{DIMENSIONS}"

# Requests created before ASR-embedding fingerprints carried an explicit model
# used this fixed worker contract. Legacy retries are safe only while the active
# model remains identical to this historical contract.
LEGACY_ASR_EMBED_MODEL_KEY = "gemini-embedding-2:1536"
