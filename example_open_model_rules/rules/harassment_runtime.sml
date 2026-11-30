Import(rules=['models/base.sml'])

# Runtime-policy path: the policy text travels inline with the rule and is sent to
# Pigeon per call against a policy-steerable base model (shieldstral). No seeding
# step is needed; the trade-off is the policy text lives in SML rather than Pigeon.
HarassmentScore: float = ClassifyWithOpenModel(
  text=CommentText,
  model='shieldstral',
  policy='Flag content that harasses, demeans, or bullies another person.',
)

HarassmentAutoHide = Rule(
  when_all=[HarassmentScore >= 0.9],
  description='Scratch comment scores at or above 0.9 against an inline harassment policy',
)

WhenRules(
  rules_any=[HarassmentAutoHide],
  then=[LabelAdd(entity=UserId, label='open-model-auto-hide')],
)
