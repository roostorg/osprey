Import(
  rules=[
    'models/base.sml',
    'models/post.sml',
  ],
)

# Each rule scores the post text against one Scratch Cinder policy via the
# runtime-policy path: the policy text is supplied inline per call against a
# policy-steerable base model, so nothing has to be seeded in Pigeon first. A hit
# at or above 0.6 applies a per-policy label. shieldstral is the base here; cope-b
# works too. Policy text is condensed from the Cinder policy documentation.

# --- Bullying / Targeting Others (Disruptive Conduct & Harassment) ---
BullyingScore: float = ClassifyWithOpenModel(
  text=PostText,
  model='shieldstral',
  policy='Flag content that attacks, insults, intimidates, demeans, or repeatedly targets a specific individual or group. Includes direct insults, name-calling, harassment, telling someone to leave, coordinated targeting, and "do not interact" lists aimed at specific users.',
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
  model='shieldstral',
  policy='Flag content that targets, insults, stereotypes, or demeans a person or group based on a protected characteristic such as race, ethnicity, nationality, religion, gender, gender identity, sexual orientation, or disability. Includes negative generalizations about a group and statements that someone is inferior or unwelcome because of their identity.',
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
  model='shieldstral',
  policy='Flag content that shares personal contact information or tries to move conversation off-platform. Includes phone numbers, email addresses, social media handles or gamertags, and requests like "message me on", "add me on", or "let us talk on" another app.',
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
  model='shieldstral',
  policy='Flag content that mentions or references self-injury or suicide, even vaguely, jokingly, or indirectly. Includes casual statements like "I want to die" or "kill me now", references to past self-harm, and ambiguous statements about not wanting to be here.',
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
  model='shieldstral',
  policy='Flag content containing profanity, abbreviated profanity, crude or vulgar slang, or song lyrics with profane or suggestive themes that are not appropriate for a platform used by children. Mild terms like "crap" or "darn" are acceptable.',
)

LanguageHit = Rule(
  when_all=[LanguageScore >= 0.6],
  description='Post scores at or above 0.6 for the Scratch inappropriate language policy',
)

WhenRules(
  rules_any=[LanguageHit],
  then=[LabelAdd(entity=UserId, label='scratch-inappropriate-language')],
)
