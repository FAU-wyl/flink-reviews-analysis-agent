---
name: comment-aspects
description: 将电商评论拆解为多个评价方面并分别判定情感；适用于质量与物流等方面并存、转折句、褒贬混合或话题归属低置信度的 Deep 复核。
---

# 多维评价拆解

按评价对象和事实切分评论，不按逗号机械拆分。只分析原文提及的方面，不补齐全部五类。

话题只使用输入中 allowed_topics 指定的分类（默认：产品质量、物流配送、客服服务、性价比、包装外观）。

- 同一话题的多个问题可以合并：“发热、充电慢”都属于产品质量，不因此判定多个不同评价方面。
- “质量很好，但物流太慢”保留产品质量 positive 与物流配送 negative，不能相互抵消后只报 neutral。
- 保留转折、否定和评价对象；避免把“客服说质量很好”误作用户亲身正面评价。
- 顶层 topic_category 取主要诉求：安全/严重故障优先，其次明确主要抱怨，再比较语义重点；不要无依据固定选择最后一句。
- 顶层情感反映整体主诉；存在强烈混合且无主诉时可用 neutral 并降低置信度，不能丢失方面级结果。

将结果写入最终 JSON 的 skill_analysis.aspects 数组：

```json
[{"topic_category": "产品质量", "sentiment_label": "positive", "confidence": 0.93, "evidence": ["质量很好"]}, {"topic_category": "物流配送", "sentiment_label": "negative", "confidence": 0.96, "evidence": ["物流太慢"]}]
```

evidence 必须来自本条原文；confidence 为 0 到 1。根据实际方面数设置顶层 is_multi_aspect。最终仍返回工作流要求的全部顶层字段，不单独输出数组。
