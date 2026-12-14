---
name: comment-complaint-risk
description: 依据评论中实际故障、伤害及维权升级意图评估客诉优先级；适用于安全隐患、严重故障、反复售后无果、监管投诉或风险判断低置信度的 Deep 复核。
---

# 客诉风险评估

风险表示内部处理优先级，不是法律责任认定，也不是对事故真实性的核实。情感强烈不等于风险高。

按最强的明确证据判定：

- low：一般不满，无明确损害或升级诉求。
- medium：明确故障、退款/换货要求、延误或重复售后问题，但无严重伤害和外部升级证据。
- high：明确监管/公开维权升级意图、严重售后失效，或明确的安全隐患。
- critical：声称已发生起火、爆炸、伤害、中毒等严重安全事件，或存在迫近人身危险，建议人工优先核验。

“没有起火”“担心会起火”“如果起火怎么办”和“已经起火”必须区分；关键词仅是复核信号，不是确认发生事故的证据。不要根据用户名、地域或主观印象推定风险。

将结果写入最终 JSON 的 skill_analysis.complaint_risk：

```json
{"level": "critical", "confidence": 0.97, "evidence": ["充电时起火"], "reason": "评论声称已发生安全事件，真实性待核验", "suggested_action": "优先转人工安全售后核验"}
```

level 仅为 low/medium/high/critical，confidence 为 0 到 1，evidence 必须来自本条原文。high/critical 对应顶层 high_risk_complaint=true，其余 false。建议仅为输出信息，不发送通知、不承诺赔偿、不执行退款或修改订单。最终仍返回工作流要求的全部顶层字段。
