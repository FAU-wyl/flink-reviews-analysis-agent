---
name: comment-aspects
description: Decomposes e-commerce reviews into multiple evaluation aspects with per-aspect sentiment; used during Deep review for mixed praise/complaints across topics such as quality vs. delivery, contrastive sentences, or low topic confidence.
---

# Multi-Aspect Decomposition

Split the review by evaluation target and factual claims rather than mechanically splitting on commas. Analyze only aspects actually mentioned in the text; do not pad all five categories.

Use only topics specified in `allowed_topics` from the input (default: `Product Quality`, `Logistics & Delivery`, `Customer Service`, `Value for Money`, `Packaging & Appearance`).

- Merge multiple issues belonging to the same topic: "overheats and charges slowly" both belong to `Product Quality` and do not make the review multi-aspect on their own.
- For "great quality, terrible shipping speed", preserve `Product Quality` as `positive` and `Logistics & Delivery` as `negative`; do not cancel them out into a bare `neutral` without aspect details.
- Preserve contrast, negation, and who made the claim; avoid treating "support claimed the quality is great" as firsthand positive user feedback.
- Choose the top-level `topic_category` by primary intent: safety/severe defects first, then the main explicit complaint, then semantic emphasis; do not arbitrarily pick the last clause.
- Top-level sentiment should reflect the overall primary intent; if strongly mixed with no dominant side, `neutral` with lower confidence is acceptable while retaining per-aspect results.

Write the result into `skill_analysis.aspects` in the final JSON:

```json
[{"topic_category": "Product Quality", "sentiment_label": "positive", "confidence": 0.93, "evidence": ["great quality"]}, {"topic_category": "Logistics & Delivery", "sentiment_label": "negative", "confidence": 0.96, "evidence": ["shipping was painfully slow"]}]
```

`evidence` must quote verbatim from the current review; `confidence` must be between `0` and `1`. Set top-level `is_multi_aspect` based on the actual number of distinct aspects. Always return all required top-level workflow fields rather than outputting this array alone.
