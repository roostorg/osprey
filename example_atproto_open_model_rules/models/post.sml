Import(rules=['models/base.sml'])

IsCreate = OperationKind == 'create'
IsUpdate = OperationKind == 'update'

Collection: str = JsonData(
  path='$.commit.collection',
  required=False,
)

# record.text is absent on image-only posts and non-post records; fall back to an
# empty string so the classify UDF always gets a str (empty text scores low).
PostTextRaw: Optional[str] = JsonData(
  path='$.commit.record.text',
  required=False,
)

PostText: str = ResolveOptional(optional_value=PostTextRaw, default_value='')
