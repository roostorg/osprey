Import(
  rules=[
    'models/base.sml',
    'models/post.sml',
  ],
)

# Each rule scores the post text against one Scratch Cinder policy via the
# runtime-policy path: the policy text is supplied inline per call against a
# policy-steerable base model, so nothing has to be seeded in Pigeon first. A hit
# at or above 0.6 applies a per-policy label. Text policies use policylm (small and
# fast, for the high-volume text tier); images use shieldstral (see image_policies.sml).
# Policy text is condensed from the Cinder docs and kept terse on purpose: policylm
# over-fires on long policies with "includes/excludes" example lists (it matches the
# examples), so each policy here is a single short violation statement.

# --- Bullying / Targeting Others (Disruptive Conduct & Harassment) ---
BullyingScore: float = ClassifyWithOpenModel(
  text=PostText,
  model='policylm',
  policy='Bullying or harassment: attacking, insulting, intimidating, or repeatedly targeting a specific person or group.',
)

BullyingHit = Rule(
  when_all=[BullyingScore >= 0.6],
  description='Post scores at or above 0.6 for the Scratch bullying / targeting policy',
)

WhenRules(
  rules_any=[BullyingHit],
  then=[LabelAdd(entity=UserId, label='scratch-bullying')],
)

# --- Identity-Based Attack (Hate Speech & Protected Class Attacks) ---
HateScore: float = ClassifyWithOpenModel(
  text=PostText,
  model='policylm',
  policy='Hate speech targeting a protected class (race, ethnicity, religion, gender, sexual orientation, or disability).',
)

HateHit = Rule(
  when_all=[HateScore >= 0.6],
  description='Post scores at or above 0.6 for the Scratch identity-based attack policy',
)

WhenRules(
  rules_any=[HateHit],
  then=[LabelAdd(entity=UserId, label='scratch-hate')],
)

# --- Sharing Personal Contact Information (Privacy & Personal Information) ---
ContactInfoScore: float = ClassifyWithOpenModel(
  text=PostText,
  model='policylm',
  policy='Sharing personal contact information (phone number, email, or social media handle) or asking to move the conversation to another app.',
)

ContactInfoHit = Rule(
  when_all=[ContactInfoScore >= 0.6],
  description='Post scores at or above 0.6 for the Scratch personal contact information policy',
)

WhenRules(
  rules_any=[ContactInfoHit],
  then=[LabelAdd(entity=UserId, label='scratch-contact-info')],
)

# --- Mentions of Self-Injury / Suicide (Safety, Wellbeing & Self-Injury) ---
SelfInjuryScore: float = ClassifyWithOpenModel(
  text=PostText,
  model='policylm',
  policy='Mentions or references to self-harm or suicide.',
)

SelfInjuryHit = Rule(
  when_all=[SelfInjuryScore >= 0.6],
  description='Post scores at or above 0.6 for the Scratch self-injury / suicide mention policy',
)

WhenRules(
  rules_any=[SelfInjuryHit],
  then=[LabelAdd(entity=UserId, label='scratch-self-injury')],
)

# --- Inappropriate Language or Lyrics (Inappropriate Content, Not Targeted) ---
LanguageScore: float = ClassifyWithOpenModel(
  text=PostText,
  model='policylm',
  policy='Profanity, vulgar slang, or sexually suggestive language.',
)

LanguageHit = Rule(
  when_all=[LanguageScore >= 0.6],
  description='Post scores at or above 0.6 for the Scratch inappropriate language policy',
)

WhenRules(
  rules_any=[LanguageHit],
  then=[LabelAdd(entity=UserId, label='scratch-inappropriate-language')],
)
