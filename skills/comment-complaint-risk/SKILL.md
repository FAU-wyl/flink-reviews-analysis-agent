---
name: comment-complaint-risk
description: Assesses customer complaint escalation priority based on actual defects, safety hazards, injury claims, or regulatory escalation intent; used during Deep review for safety incidents, severe failures, unresolved after-sales disputes, or low-confidence risk checks.
---

# Complaint Risk Assessment

Risk level reflects internal triage priority, not legal liability determination or verification of factual truth. Strong negative emotion alone does not mean high risk.

Classify by the strongest explicit evidence present in the review:

- `low`: General dissatisfaction with no concrete harm or escalation intent.
- `medium`: Explicit defect, refund/replacement demand, delivery delay, or repeated after-sales friction without severe harm or external escalation evidence.
- `high`: Explicit intent to escalate to regulators or public complaint channels, severe after-sales breakdown, or a clear safety hazard.
- `critical`: Claims of an active or occurred severe safety incident such as fire, explosion, personal injury, or poisoning, or imminent physical danger requiring urgent manual verification.

Distinguish "did not catch fire", "worried it might catch fire", and "already caught fire"; keywords are review triggers rather than proof an incident occurred. Never infer risk from username, region, or subjective assumptions.

Write the result into `skill_analysis.complaint_risk` in the final JSON:

```json
{"level": "critical", "confidence": 0.97, "evidence": ["caught fire while charging"], "reason": "Review claims a safety incident occurred; requires manual verification", "suggested_action": "Escalate immediately to safety and after-sales specialists for manual verification"}
```

`level` must be one of `low`/`medium`/`high`/`critical`, `confidence` must be between `0` and `1`, and `evidence` must quote verbatim from the current review. `high`/`critical` map to top-level `high_risk_complaint=true`; otherwise `false`. The suggested action is informational output only: do not send notifications, promise compensation, issue refunds, or modify orders. Always return all required top-level workflow fields.
