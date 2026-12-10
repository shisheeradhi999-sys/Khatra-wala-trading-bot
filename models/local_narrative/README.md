# Optional local narrative model

HAISE uses this pinned, CPU-only ONNX embedding model to provide nearest-topic
prototype candidates for already-collected public text. It is not fine-tuned on
HAISE trading outcomes. Similarity values are not probabilities and do not
identify a token, establish source authenticity, change risk gates, or create
orders.

- Model: `sentence-transformers/all-MiniLM-L6-v2`
- Revision: `10dbd2f06a8baf40ad285b037edda610c1b9a57c`
- License: Apache-2.0 per the Hugging Face model card
- ONNX file: `onnx/model.onnx`, 90,405,214 bytes
- Expected SHA-256: `6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452`
- Runtime: ONNX Runtime CPU provider, one intra-op and inter-op thread
- Tokenizer: pinned revision's `tokenizer.json`

The source model card is <https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2>.
If an asset is absent or its ONNX digest differs, HAISE falls back to deterministic
keyword tags and records the model status instead of silently using an unverified
artifact.
