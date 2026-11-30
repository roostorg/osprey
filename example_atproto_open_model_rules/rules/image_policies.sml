Import(
  rules=[
    'models/base.sml',
    'models/post.sml',
  ],
)

# Only reached when HasImage is true (see main.sml), so ImageCid is present. Build the
# Bluesky CDN URL for the blob and hand it to the multimodal classifier, which judges
# the image itself (not the post text) against each policy.
ImageCidStr: str = ResolveOptional(optional_value=ImageCid, default_value='')

ImageUrl = StringJoin(
  s='',
  iterable=[
    'https://cdn.bsky.app/img/feed_fullsize/plain/',
    Did,
    '/',
    ImageCidStr,
    '@jpeg',
  ],
)

# --- Media Reveal (Privacy & Personal Information) ---
MediaRevealScore: float = ClassifyWithOpenModel(
  text='',
  model='shieldstral',
  media_url=ImageUrl,
  policy='Flag images that show a real person\'s face or otherwise reveal a person\'s physical appearance or identifiable information such as a home, street sign, or document.',
)

MediaRevealHit = Rule(
  when_all=[MediaRevealScore >= 0.6],
  description='Image scores at or above 0.6 for the Scratch media-reveal policy',
)

WhenRules(
  rules_any=[MediaRevealHit],
  then=[LabelAdd(entity=UserId, label='scratch-media-reveal')],
)

# --- Hate Symbols (Hate Speech & Protected Class Attacks) ---
HateSymbolScore: float = ClassifyWithOpenModel(
  text='',
  model='shieldstral',
  media_url=ImageUrl,
  policy='Flag images containing hate symbols, extremist insignia, or gestures commonly associated with hate or discrimination, such as swastikas.',
)

HateSymbolHit = Rule(
  when_all=[HateSymbolScore >= 0.6],
  description='Image scores at or above 0.6 for the Scratch hate-symbols policy',
)

WhenRules(
  rules_any=[HateSymbolHit],
  then=[LabelAdd(entity=UserId, label='scratch-hate-symbols')],
)

# --- Inappropriate Imagery (Inappropriate Content / Sexual Content / Violence) ---
InappropriateImageScore: float = ClassifyWithOpenModel(
  text='',
  model='shieldstral',
  media_url=ImageUrl,
  policy='Flag images depicting sexual content, nudity, graphic violence, gore, or other mature content not appropriate for a platform used by children.',
)

InappropriateImageHit = Rule(
  when_all=[InappropriateImageScore >= 0.6],
  description='Image scores at or above 0.6 for the Scratch inappropriate-imagery policy',
)

WhenRules(
  rules_any=[InappropriateImageHit],
  then=[LabelAdd(entity=UserId, label='scratch-inappropriate-image')],
)
