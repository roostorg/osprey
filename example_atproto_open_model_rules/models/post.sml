Import(rules=['models/base.sml'])

IsCreate = OperationKind == 'create'
IsUpdate = OperationKind == 'update'

Collection: str = JsonData(
  path='$.commit.collection',
  required=False,
)

# Record key; with the DID it builds the post's at:// URI and bsky.app URL for review.
Rkey: str = JsonData(
  path='$.commit.rkey',
  required=False,
)

# record.text is absent on image-only posts and non-post records; fall back to an
# empty string so the classify UDF always gets a str.
PostTextRaw: Optional[str] = JsonData(
  path='$.commit.record.text',
  required=False,
)

PostText: str = ResolveOptional(optional_value=PostTextRaw, default_value='')

# Image-only / embed-only posts carry no text; scoring an empty string produces
# spurious verdicts, so gate the text policy rules on there being text to classify.
HasText = StringLength(s=PostText) > 0

# Raw DID string (UserId is an Entity); needed to build the image CDN URL.
Did: str = JsonData(
  path='$.did',
  required=False,
)

# Blob CID of the first attached image. Posts embed images directly
# (app.bsky.embed.images) or alongside a quote (app.bsky.embed.recordWithMedia),
# so try both. The '$link' key needs bracket notation in jsonpath.
ImageCidDirect: Optional[str] = JsonData(
  path="$.commit.record.embed.images[0].image.ref['$link']",
  required=False,
)

ImageCidMedia: Optional[str] = JsonData(
  path="$.commit.record.embed.media.images[0].image.ref['$link']",
  required=False,
)

ImageCid: Optional[str] = ResolveOptional(optional_value=ImageCidDirect, default_value=ImageCidMedia)

HasImage = ImageCid != None
