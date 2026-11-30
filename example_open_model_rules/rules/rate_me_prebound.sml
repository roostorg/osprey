Import(rules=['models/base.sml'])

# Pre-bound path: 'rate-me' names a policy already seeded in Pigeon (one of the 94
# Scratch policies on the scratch-poc branch). The policy text lives in Pigeon, so
# the rule only references the policy id. This mirrors how Coop consumes the same
# policies, which is the point of the PoC: Osprey is the second consumer.
RateMeScore: float = ClassifyWithOpenModel(text=CommentText, model='rate-me')

RateMeAutoHide = Rule(
  when_all=[RateMeScore >= 0.9],
  description='Scratch comment scores at or above 0.9 against the seeded rate-me policy',
)

RateMeNeedsReview = Rule(
  when_all=[
    RateMeScore >= 0.6,
    RateMeScore < 0.9,
  ],
  description='Scratch comment scores in the 0.6 to 0.9 band against the seeded rate-me policy',
)

WhenRules(
  rules_any=[RateMeAutoHide],
  then=[LabelAdd(entity=UserId, label='open-model-auto-hide')],
)

WhenRules(
  rules_any=[RateMeNeedsReview],
  then=[LabelAdd(entity=UserId, label='open-model-needs-review')],
)
