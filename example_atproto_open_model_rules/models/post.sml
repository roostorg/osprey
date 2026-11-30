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
# spurious verdicts, so gate the policy rules on there being text to classify.
# (Image content is not scored yet; see the open-model UDF notes.)
HasText = StringLength(s=PostText) > 0
